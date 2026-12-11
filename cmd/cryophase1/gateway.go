package main

import (
	"context"
	"errors"
	"flag"
	"net/http"
	"os"
	"time"

	"cryovault/internal/archive"
)

func runGateway(ctx context.Context, svc *archive.Service, args []string) error {
	fs := flag.NewFlagSet("s3", flag.ContinueOnError)
	var c archive.GatewayConfig
	var addr, cert, key string
	var lab bool
	fs.StringVar(&addr, "listen", "127.0.0.1:9000", "listen address")
	fs.StringVar(&cert, "tls-cert", "", "TLS certificate")
	fs.StringVar(&key, "tls-key", "", "TLS key")
	fs.BoolVar(&lab, "lab-http", false, "allow HTTP on the loopback listener only")
	fs.StringVar(&c.Bucket, "bucket", "", "bucket for the configured credential")
	fs.StringVar(&c.Region, "region", "us-east-1", "SigV4 region")
	fs.StringVar(&c.StagingRoot, "stage", "", "absolute shared staging mount path")
	fs.StringVar(&c.Copies[0].VolumeID, "first-volume", "", "registered primary volume ID")
	fs.StringVar(&c.Copies[0].Barcode, "first-tape", "", "registered primary barcode")
	fs.StringVar(&c.Copies[1].VolumeID, "second-volume", "", "registered secondary volume ID")
	fs.StringVar(&c.Copies[1].Barcode, "second-tape", "", "registered secondary barcode")
	fs.Int64Var(&c.UploadQuota, "upload-quota", 0, "shared upload bytes")
	fs.Int64Var(&c.RecallQuota, "recall-quota", 0, "shared recall bytes")
	fs.Int64Var(&c.CopyOverhead, "copy-overhead", 4194304, "additional capacity per copy in bytes")
	fs.DurationVar(&c.MultipartIdle, "multipart-idle", 24*time.Hour, "idle timeout before aborting an open Multipart upload")
	fs.IntVar(&c.MaxRestoreDays, "max-restore-days", 7, "maximum days per recall request")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if lab && (len(addr) < 10 || addr[:10] != "127.0.0.1:") {
		return errors.New("lab HTTP requires a loopback address")
	}
	if !lab && (cert == "" || key == "") {
		return errors.New("TLS certificate and key are required")
	}
	c.AccessKey, c.SecretKey = os.Getenv("CRYO_S3_ACCESS_KEY"), os.Getenv("CRYO_S3_SECRET_KEY")
	c.Principal = os.Getenv("CRYO_S3_PRINCIPAL")
	g, err := archive.NewGateway(svc, c)
	if err != nil {
		return err
	}
	server := &http.Server{Addr: addr, Handler: g, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second}
	go g.Maintain(ctx)
	go func() {
		<-ctx.Done()
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if server.Shutdown(stop) != nil {
			server.Close()
		}
	}()
	if lab {
		err = server.ListenAndServe()
	} else {
		err = server.ListenAndServeTLS(cert, key)
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
