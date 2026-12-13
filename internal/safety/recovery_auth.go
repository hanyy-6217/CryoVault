package safety

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// RecoverySigner grants a principal the recovery-approval role in one cluster.
// A trusted deployment source supplies these bindings.
type RecoverySigner struct {
	Principal string
	Scope     string
	Key       ed25519.PublicKey
}

type SignedRecoveryVote struct {
	Principal string
	Signature []byte
}

// RecoveryAuthorizer holds an immutable snapshot of the enabled signers. The
// control plane loads the current snapshot before authorization and application.
type RecoveryAuthorizer struct {
	signers map[[2]string][ed25519.PublicKeySize]byte
}

func NewRecoveryAuthorizer(grants []RecoverySigner) (*RecoveryAuthorizer, error) {
	keys := make(map[[ed25519.PublicKeySize]byte]string)
	signers := make(map[[2]string][ed25519.PublicKeySize]byte, len(grants))
	for _, grant := range grants {
		if !etcdIdentity.MatchString(grant.Principal) || !etcdIdentity.MatchString(grant.Scope) ||
			len(grant.Key) != ed25519.PublicKeySize {
			return nil, ErrDenied
		}
		key := [ed25519.PublicKeySize]byte(grant.Key)
		if key == ([ed25519.PublicKeySize]byte{}) {
			return nil, ErrDenied
		}
		if previous, used := keys[key]; used && previous != grant.Principal {
			return nil, ErrDenied
		}
		identity := [2]string{grant.Scope, grant.Principal}
		if _, exists := signers[identity]; exists {
			return nil, ErrDenied
		}
		keys[key], signers[identity] = grant.Principal, key
	}
	return &RecoveryAuthorizer{signers: signers}, nil
}

// RecoveryVotePayload is the byte representation signed by each approver.
// The domain tag separates these votes from other uses of the signing key.
func RecoveryVotePayload(req RecoveryRequest, principal string) []byte {
	message, _ := json.Marshal(struct {
		Domain    string
		Principal string
		Request   RecoveryRequest
	}{"cryovault.recovery.approval.v1", principal, req})
	return message
}

// PrepareRecoveryVote validates an offline signing request and emits exactly
// the bytes the authority verifies. It does not establish a principal's grant.
func PrepareRecoveryVote(req RecoveryRequest, principal string) ([]byte, error) {
	if !validRecoveryRequest(req, req.Scope) || !etcdIdentity.MatchString(principal) {
		return nil, ErrDenied
	}
	return RecoveryVotePayload(req, principal), nil
}

func (a *RecoveryAuthorizer) verify(req RecoveryRequest, votes [2]SignedRecoveryVote) ([2]RecoveryApproval, error) {
	var verified [2]RecoveryApproval
	if a == nil || votes[0].Principal == votes[1].Principal {
		return verified, ErrDenied
	}
	for index, vote := range votes {
		key, granted := a.signers[[2]string{req.Scope, vote.Principal}]
		if !granted || !ed25519.Verify(key[:], RecoveryVotePayload(req, vote.Principal), vote.Signature) {
			return [2]RecoveryApproval{}, ErrDenied
		}
		digest := sha256.Sum256(key[:])
		verified[index] = RecoveryApproval{Approver: vote.Principal, Request: req,
			SignerKeySHA256: hex.EncodeToString(digest[:])}
	}
	return recoveryApprovals(req, verified)
}

// AuthorizeSignedRecovery validates two currently granted principals before
// freezing the permit. Evidence collection and transport authentication belong
// to the caller. Only principal names and key fingerprints enter the journal.
func (s *EtcdStops) AuthorizeSignedRecovery(ctx context.Context, req RecoveryRequest, authorizer *RecoveryAuthorizer,
	votes [2]SignedRecoveryVote, mirror Reader) (RecoveryPermit, error) {
	if !s.validRecovery(req) {
		return RecoveryPermit{}, ErrDenied
	}
	verified, err := authorizer.verify(req, votes)
	if err != nil {
		return RecoveryPermit{}, err
	}
	return s.authorizeVerifiedRecovery(ctx, req, verified, mirror, revisionOf(s.signerRegistryKey(), gatewayKV{}))
}

// ApplySignedRecovery checks the current grants and requires the exact signer
// identities from the persisted permit before advancing the epoch.
func (s *EtcdStops) ApplySignedRecovery(ctx context.Context, req RecoveryRequest, authorizer *RecoveryAuthorizer,
	votes [2]SignedRecoveryVote, mirror Reader) (RecoveryResult, error) {
	if !s.validRecovery(req) {
		return RecoveryResult{}, ErrDenied
	}
	verified, err := authorizer.verify(req, votes)
	if err != nil {
		return RecoveryResult{}, err
	}
	return s.applyVerifiedRecovery(ctx, req, verified, mirror, revisionOf(s.signerRegistryKey(), gatewayKV{}))
}

// AuthorizeRegisteredRecovery uses the cluster's durable signer registry.
// The registry must be written by the identity authority, not the recovery caller.
func (s *EtcdStops) AuthorizeRegisteredRecovery(ctx context.Context, req RecoveryRequest,
	votes [2]SignedRecoveryVote, mirror Reader) (RecoveryPermit, error) {
	proofs, guard, err := s.registeredRecoveryProof(ctx, req, votes)
	if err != nil {
		return RecoveryPermit{}, err
	}
	return s.authorizeVerifiedRecovery(ctx, req, proofs, mirror, guard)
}

// ApplyRegisteredRecovery requires the same signer registry revision as the
// permit and compares it again atomically with the RUNNING transition.
func (s *EtcdStops) ApplyRegisteredRecovery(ctx context.Context, req RecoveryRequest,
	votes [2]SignedRecoveryVote, mirror Reader) (RecoveryResult, error) {
	proofs, guard, err := s.registeredRecoveryProof(ctx, req, votes)
	if err != nil {
		return RecoveryResult{}, err
	}
	return s.applyVerifiedRecovery(ctx, req, proofs, mirror, guard)
}

func (s *EtcdStops) registeredRecoveryProof(ctx context.Context, req RecoveryRequest,
	votes [2]SignedRecoveryVote) ([2]RecoveryApproval, gatewayCompare, error) {
	var empty [2]RecoveryApproval
	if !s.validRecovery(req) {
		return empty, gatewayCompare{}, ErrDenied
	}
	key := s.signerRegistryKey()
	rows, err := s.view(ctx, key)
	if err != nil {
		return empty, gatewayCompare{}, err
	}
	row := rows[0]
	if row.Mod == "" {
		return empty, gatewayCompare{}, ErrDenied
	}
	var grants []RecoverySigner
	if json.Unmarshal(row.Value, &grants) != nil {
		return empty, gatewayCompare{}, fmt.Errorf("%w: invalid recovery signer registry", ErrUnavailable)
	}
	for _, grant := range grants {
		if grant.Scope != s.cluster {
			return empty, gatewayCompare{}, ErrDenied
		}
	}
	authorizer, err := NewRecoveryAuthorizer(grants)
	if err != nil {
		return empty, gatewayCompare{}, err
	}
	proofs, err := authorizer.verify(req, votes)
	return proofs, revisionOf(key, row), err
}
