package scheduler

// TapeHealth is the scheduling interpretation of one drive's current,
// identity-bound TapeAlert observation. The inventory collector supplies it for
// managed physical drives. A failed or contradictory observation is isolated.
type TapeHealth uint8

const (
	TapeHealthUnmanaged TapeHealth = iota
	TapeHealthReady
	TapeHealthCleanSoon
	TapeHealthCleanNow
	TapeHealthIsolated
)

// AssessTapeAlerts consumes the codes from a complete TapeAlert Response page.
// A nil slice means no valid observation; a non-nil empty slice means no flags.
// Cleaning is considered only for the two cleaning request flags. The caller
// reconciles any other active flags independently before restoring service.
func AssessTapeAlerts(codes []string) TapeHealth {
	if codes == nil {
		return TapeHealthIsolated
	}
	result := TapeHealthReady
	for _, code := range codes {
		switch code {
		case "14h": // IBM Clean now
			result = TapeHealthCleanNow
		case "15h": // IBM Clean periodic
			if result == TapeHealthReady {
				result = TapeHealthCleanSoon
			}
		default:
			return TapeHealthIsolated
		}
	}
	return result
}

func (state ResourceState) permitsData() bool {
	return state.TapeHealth == TapeHealthUnmanaged || state.TapeHealth == TapeHealthReady ||
		state.TapeHealth == TapeHealthCleanSoon
}

func (state ResourceState) permitsCleaning(priority Priority, cartridge ResourceState) bool {
	requested := (state.TapeHealth == TapeHealthCleanNow && priority == Emergency) ||
		(state.TapeHealth == TapeHealthCleanSoon && priority == Maintenance)
	return requested && state.ResidentVolume == "" && cartridge.CleaningCartridge && cartridge.CleaningUsesRemaining > 0
}
