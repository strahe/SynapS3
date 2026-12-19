package main

import (
	"context"
	"fmt"
	"io"
	"text/tabwriter"
	"time"

	"github.com/strahe/synaps3/internal/app"
	"github.com/strahe/synaps3/internal/config"
	"github.com/strahe/synaps3/internal/db"
	"github.com/strahe/synaps3/internal/db/repository"
	"github.com/urfave/cli/v3"
)

func cacheCommand() *cli.Command {
	return &cli.Command{
		Name:  "cache",
		Usage: "manage the local cache directory",
		Commands: []*cli.Command{
			{
				Name:  "takeover",
				Usage: "use an empty cache directory in place of a lost one",
				Flags: []cli.Flag{
					&cli.BoolFlag{Name: "yes", Usage: "take over the cache directory after listing what is lost"},
					&cli.BoolFlag{Name: "json", Usage: "output as JSON"},
				},
				Action: func(ctx context.Context, cmd *cli.Command) error {
					if cmd.Args().Len() > 0 {
						return fmt.Errorf("unexpected argument %q, cache takeover takes no positional arguments", cmd.Args().First())
					}
					src, err := configSourceFromCommand(cmd)
					if err != nil {
						return err
					}
					return runCacheTakeover(ctx, src, cmd.Root().Writer, cmd.Bool("yes"), cmd.Bool("json"))
				},
			},
		},
	}
}

func runCacheTakeover(ctx context.Context, src config.Source, w io.Writer, confirmed, asJSON bool) (retErr error) {
	ctx, cfg, database, closeDB, err := loadConfigAndDB(ctx, src)
	if err != nil {
		return err
	}
	defer closeDB()
	defer reportLockLoss(ctx, &retErr)

	if err := db.RunMigrations(ctx, database); err != nil {
		return fmt.Errorf("running migrations: %w", err)
	}
	var report *repository.CacheLossReport
	applied, err := app.TakeOverCache(ctx, app.CacheTakeoverOptions{
		Database: database,
		CacheDir: cfg.Cache.Dir,
		Confirm: func(lost *repository.CacheLossReport) (bool, error) {
			report = lost
			if asJSON {
				return confirmed, nil
			}
			return confirmed, writeCacheLossReport(w, cfg.Cache.Dir, lost)
		},
	})
	if err != nil {
		return err
	}
	if asJSON {
		return writeAdminJSON(w, newCacheTakeoverOutput(cfg.Cache.Dir, report, applied))
	}
	if !applied {
		_, err = fmt.Fprintln(w, "The cache was not taken over. A takeover cannot be undone, so check that cache.dir is the directory you want to use, then run this command again with --yes.")
		return err
	}
	_, err = fmt.Fprintf(w, "The database now uses %s as its cache directory. Start SynapS3.\n", cfg.Cache.Dir)
	return err
}

type cacheTakeoverOutput struct {
	CacheDir         string                       `json:"cache_dir"`
	Wallet           string                       `json:"wallet"`
	ChainID          int64                        `json:"chain_id"`
	Versions         []cacheTakeoverVersionOutput `json:"versions"`
	MultipartUploads []cacheTakeoverUploadOutput  `json:"multipart_uploads"`
	Applied          bool                         `json:"applied"`
}

type cacheTakeoverVersionOutput struct {
	Bucket                       string    `json:"bucket"`
	Key                          string    `json:"key"`
	VersionID                    string    `json:"version_id"`
	Size                         int64     `json:"size"`
	CreatedAt                    time.Time `json:"created_at"`
	AwaitingProviderConfirmation bool      `json:"awaiting_provider_confirmation"`
}

type cacheTakeoverUploadOutput struct {
	Bucket    string    `json:"bucket"`
	Key       string    `json:"key"`
	UploadID  string    `json:"upload_id"`
	Parts     int64     `json:"parts"`
	Bytes     int64     `json:"bytes"`
	CreatedAt time.Time `json:"created_at"`
}

func newCacheTakeoverOutput(cacheDir string, report *repository.CacheLossReport, applied bool) cacheTakeoverOutput {
	out := cacheTakeoverOutput{
		CacheDir: cacheDir, Wallet: report.Payer, ChainID: report.ChainID, Applied: applied,
		Versions:         make([]cacheTakeoverVersionOutput, 0, len(report.Versions)),
		MultipartUploads: make([]cacheTakeoverUploadOutput, 0, len(report.Uploads)),
	}
	for _, version := range report.Versions {
		out.Versions = append(out.Versions, cacheTakeoverVersionOutput{
			Bucket: version.Bucket, Key: version.Key, VersionID: version.VersionID, Size: version.Size,
			CreatedAt: version.CreatedAt.UTC(), AwaitingProviderConfirmation: version.AtProvider,
		})
	}
	for _, upload := range report.Uploads {
		out.MultipartUploads = append(out.MultipartUploads, cacheTakeoverUploadOutput{
			Bucket: upload.Bucket, Key: upload.Key, UploadID: upload.UploadID, Parts: upload.Parts, Bytes: upload.Bytes,
			CreatedAt: upload.CreatedAt.UTC(),
		})
	}
	return out
}

func writeCacheLossReport(w io.Writer, cacheDir string, report *repository.CacheLossReport) error {
	if err := writeAdminRows(w, "Cache Takeover", []adminOutputRow{
		{Name: "Cache directory", Value: cacheDir},
		{Name: "Wallet", Value: report.Payer},
		{Name: "Chain ID", Value: fmt.Sprint(report.ChainID)},
	}); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(w); err != nil {
		return err
	}
	if len(report.Versions) == 0 {
		if _, err := fmt.Fprintln(w, "No object versions had data only in the lost cache."); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintf(w, "Object versions whose data existed only in the lost cache: %d\n", len(report.Versions)); err != nil {
			return err
		}
		tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
		_, _ = fmt.Fprintln(tw, "BUCKET\tKEY\tVERSION ID\tSIZE\tCREATED\tNOTE")
		parked := 0
		for _, version := range report.Versions {
			note := ""
			if version.AtProvider {
				note = "awaiting provider confirmation"
				parked++
			}
			_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n", version.Bucket, version.Key, version.VersionID,
				formatAdminBytes(version.Size), version.CreatedAt.UTC().Format(time.RFC3339), note)
		}
		if err := tw.Flush(); err != nil {
			return err
		}
		if _, err := fmt.Fprintln(w, "These versions stay listed as unavailable. A normal delete hides them. Reuploading the same content to the same bucket restores a lost version only in unencrypted buckets. After takeover, SynapS3 cancels encrypted uploads that lost their only source before transfer began. You can permanently delete a version once its storage work ends."); err != nil {
			return err
		}
		if parked > 0 {
			if _, err := fmt.Fprintln(w, "A version awaiting provider confirmation has a copy at a storage provider and becomes readable if the provider confirms it."); err != nil {
				return err
			}
		}
	}
	if _, err := fmt.Fprintln(w); err != nil {
		return err
	}
	if len(report.Uploads) == 0 {
		_, err := fmt.Fprint(w, "No multipart uploads are in progress.\n\n")
		return err
	}
	if _, err := fmt.Fprintf(w, "Multipart uploads in progress that will be cancelled: %d\n", len(report.Uploads)); err != nil {
		return err
	}
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "BUCKET\tKEY\tUPLOAD ID\tPARTS\tSIZE\tCREATED")
	for _, upload := range report.Uploads {
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%s\t%s\n", upload.Bucket, upload.Key, upload.UploadID, upload.Parts,
			formatAdminBytes(upload.Bytes), upload.CreatedAt.UTC().Format(time.RFC3339))
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	_, err := fmt.Fprint(w, "Clients must start these uploads again.\n\n")
	return err
}
