package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/strahe/synaps3/internal/admin"
	"github.com/strahe/synaps3/internal/app"
	"github.com/strahe/synaps3/internal/buildinfo"
	"github.com/strahe/synaps3/internal/config"
	"github.com/strahe/synaps3/internal/db"
	"github.com/strahe/synaps3/internal/errtext"
	"github.com/strahe/synaps3/internal/objectcrypt"
	"github.com/strahe/synaps3/internal/observability"
	"github.com/strahe/synaps3/internal/provider"
	"github.com/strahe/synaps3/internal/synapse"
	"github.com/strahe/synaps3/internal/walletoperation"
	sdk "github.com/strahe/synapse-go"
	sdkstorage "github.com/strahe/synapse-go/storage"
	sdktypes "github.com/strahe/synapse-go/types"
	"github.com/uptrace/bun"
	"github.com/urfave/cli/v3"
)

const configEnvVar = "SYNAPS3_CONFIG"

func main() {
	if err := newRootCommand().Run(context.Background(), os.Args); err != nil {
		fmt.Fprintf(os.Stderr, "fatal: %s\n", errtext.Format(err))
		os.Exit(1)
	}
}

func newRootCommand() *cli.Command {
	return &cli.Command{
		Name:        "synaps3",
		Usage:       "S3-compatible gateway to Filecoin",
		HideVersion: true,
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:    "config",
				Aliases: []string{"c"},
				Usage:   "path to TOML config file; defaults to ~/.synaps3/config.toml",
			},
		},
		Action: func(_ context.Context, cmd *cli.Command) error {
			if cmd.Args().Len() > 0 {
				return fmt.Errorf("unknown command %q, run --help for available commands", cmd.Args().First())
			}
			return cli.ShowRootCommandHelp(cmd)
		},
		Commands: []*cli.Command{
			initCommand(),
			serveCommand(),
			migrateCommand(),
			cacheCommand(),
			providerCommand(),
			walletCommand(),
			adminAuthCommand(),
			adminCommand(),
			versionCommand(),
		},
	}
}

func initCommand() *cli.Command {
	return &cli.Command{
		Name:  "init",
		Usage: "initialize config and runtime directories",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:  "dir",
				Usage: "app data directory to initialize; defaults to ~/.synaps3",
			},
		},
		Action: func(_ context.Context, cmd *cli.Command) error {
			if cmd.Args().Len() > 0 {
				return fmt.Errorf("unexpected argument %q, init takes no positional arguments", cmd.Args().First())
			}
			if cmd.Root().IsSet("config") {
				return fmt.Errorf("init does not use --config; use --dir to choose the app data directory")
			}

			result, err := config.InitAppDataDir(config.InitOptions{Dir: cmd.String("dir")})
			if err != nil {
				return err
			}

			return writeInitResult(cmd, result)
		},
	}
}

func writeInitResult(cmd *cli.Command, result config.InitResult) error {
	adminPasswordLine := ""
	if shouldPrintInitialAdminPassword(cmd.Root().Writer) {
		adminPasswordLine = fmt.Sprintf("Admin username: admin\nAdmin initial password: %s\n", result.AdminInitialPassword)
	} else {
		passwordPath, err := config.WriteAdminInitialPasswordFile(result.Dir, result.AdminInitialPassword)
		if err != nil {
			return err
		}
		adminPasswordLine = fmt.Sprintf("Admin username: admin\nAdmin initial password file: %s\n", passwordPath)
	}
	output := fmt.Sprintf(
		"Initialized SynapS3 app data directory: %s\nConfig: %s\n%sBefore serving, set database.dsn (a PostgreSQL connection URL) and filecoin.private_key in the config file, or SYNAPS3_DATABASE_DSN and SYNAPS3_FILECOIN_PRIVATE_KEY.\n",
		result.Dir,
		result.ConfigPath,
		adminPasswordLine,
	)
	if result.DefaultDir {
		output += "Next: synaps3 serve\n"
	} else {
		output += fmt.Sprintf("Next: synaps3 serve --config %s\n", result.ConfigPath)
	}

	n, err := cmd.Root().Writer.Write([]byte(output))
	if err != nil {
		return fmt.Errorf("writing init output: %w", err)
	}
	if n != len(output) {
		return io.ErrShortWrite
	}
	return nil
}

func shouldPrintInitialAdminPassword(w io.Writer) bool {
	file, ok := w.(*os.File)
	if !ok || file != os.Stdout {
		return false
	}
	info, err := file.Stat()
	if err != nil {
		return false
	}
	return info.Mode()&os.ModeCharDevice != 0
}

func serveCommand() *cli.Command {
	return &cli.Command{
		Name:  "serve",
		Usage: "start the S3 gateway server",
		Action: func(ctx context.Context, cmd *cli.Command) error {
			if cmd.Args().Len() > 0 {
				return fmt.Errorf("unexpected argument %q, serve takes no positional arguments", cmd.Args().First())
			}
			src, err := configSourceFromCommand(cmd)
			if err != nil {
				return err
			}
			return runServe(ctx, src)
		},
	}
}

func migrateCommand() *cli.Command {
	return &cli.Command{
		Name:  "migrate",
		Usage: "run database migrations and exit",
		Flags: []cli.Flag{
			&cli.BoolFlag{
				Name:  "force-unlock",
				Usage: "release a migration lock left by a killed run, then exit; only use it when no migration is in progress",
			},
		},
		Action: func(ctx context.Context, cmd *cli.Command) error {
			if cmd.Args().Len() > 0 {
				return fmt.Errorf("unexpected argument %q, migrate takes no positional arguments", cmd.Args().First())
			}
			src, err := configSourceFromCommand(cmd)
			if err != nil {
				return err
			}
			if cmd.Bool("force-unlock") {
				return runForceUnlock(ctx, src)
			}
			return runMigrate(ctx, src)
		},
	}
}

func versionCommand() *cli.Command {
	return &cli.Command{
		Name:  "version",
		Usage: "print version information",
		Action: func(_ context.Context, _ *cli.Command) error {
			fmt.Println(buildinfo.String())
			return nil
		},
	}
}

func configSourceFromCommand(cmd *cli.Command) (config.Source, error) {
	path, explicit := configPathFromCommand(cmd)
	return config.ResolveSource(path, explicit)
}

func configPathFromCommand(cmd *cli.Command) (string, bool) {
	root := cmd.Root()
	if root.IsSet("config") {
		return root.String("config"), true
	}
	if envPath := strings.TrimSpace(os.Getenv(configEnvVar)); envPath != "" {
		return envPath, true
	}
	return root.String("config"), false
}

func configSourceExplicitlyProvided(cmd *cli.Command) bool {
	_, explicit := configPathFromCommand(cmd)
	return explicit
}

// loadConfigAndDB is the shared setup used by every command that opens the
// database. It loads config, opens the database and makes this process the
// only SynapS3 process using it, but does NOT run full config validation,
// so that commands like "migrate" only need DB-related config (not S3 credentials etc.).
// The returned context ends with cause db.ErrInstanceLockLost when another
// SynapS3 process takes the database over, and the pool is then closed at once.
// closeDB closes the pool, then lets other processes use the database.
func loadConfigAndDB(ctx context.Context, src config.Source) (_ context.Context, _ *config.Config, _ *bun.DB, closeDB func(), _ error) {
	cfg, err := config.LoadSource(src)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("loading config: %w", err)
	}
	errtext.Configure(cfg.Filecoin.RPCURL, cfg.Filecoin.PrivateKey, cfg.Admin.Auth.SessionSecret, cfg.Admin.Auth.PasswordHash)

	database, err := db.New(cfg.Database)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("opening database: %w", err)
	}

	lockCtx, release, err := db.LockInstance(ctx, cfg.Database)
	if err != nil {
		_ = database.Close()
		return nil, nil, nil, nil, err
	}
	context.AfterFunc(lockCtx, func() {
		if errors.Is(context.Cause(lockCtx), db.ErrInstanceLockLost) {
			_ = database.Close()
		}
	})
	closeDB = func() {
		_ = database.Close()
		release()
	}

	if err := db.Ping(lockCtx, database); err != nil {
		closeDB()
		return nil, nil, nil, nil, fmt.Errorf("pinging database: %w", err)
	}

	return lockCtx, cfg, database, closeDB, nil
}

// reportLockLoss makes a command whose database another SynapS3 process took
// over return db.ErrInstanceLockLost.
func reportLockLoss(lockCtx context.Context, err *error) {
	if errors.Is(context.Cause(lockCtx), db.ErrInstanceLockLost) && !errors.Is(*err, db.ErrInstanceLockLost) {
		*err = errors.Join(db.ErrInstanceLockLost, *err)
	}
}

func runMigrate(ctx context.Context, src config.Source) (retErr error) {
	ctx, _, database, closeDB, err := loadConfigAndDB(ctx, src)
	if err != nil {
		return err
	}
	defer closeDB()
	defer reportLockLoss(ctx, &retErr)

	slog.Info("running database migrations")
	if err := db.RunMigrations(ctx, database); err != nil {
		return fmt.Errorf("running migrations: %w", err)
	}
	slog.Info("migrations completed successfully")
	return nil
}

func runForceUnlock(ctx context.Context, src config.Source) (retErr error) {
	ctx, _, database, closeDB, err := loadConfigAndDB(ctx, src)
	if err != nil {
		return err
	}
	defer closeDB()
	defer reportLockLoss(ctx, &retErr)

	if err := db.ForceUnlockMigrations(ctx, database); err != nil {
		return err
	}
	slog.Info("migration lock released")
	return nil
}

func runServe(ctx context.Context, src config.Source) (retErr error) {
	ctx, cfg, database, closeDB, err := loadConfigAndDB(ctx, src)
	if err != nil {
		return err
	}
	defer closeDB()
	defer reportLockLoss(ctx, &retErr)

	settingsSvc, err := admin.NewSettingsService(cfg, src)
	if err != nil {
		return fmt.Errorf("initializing settings service: %w", err)
	}

	// Full config validation — only required for serve, not migrate.
	if fieldErrs := cfg.FieldValidationErrors(); len(fieldErrs) > 0 {
		if shouldStartSetupMode(fieldErrs) {
			return runSetupMode(ctx, cfg, settingsSvc, fieldErrs)
		}
		return fmt.Errorf("validating config: %w", joinFieldErrors(fieldErrs))
	}

	// Set up structured logging so migration and runtime logs use the configured level/format.
	logger := setupLogger(cfg.Logging)
	slog.SetDefault(logger)

	logger.Info("starting SynapS3",
		"version", buildinfo.Version,
		"port", cfg.Server.Port,
		"network", cfg.Filecoin.Network,
		"db_driver", cfg.Database.Driver,
	)

	ctx, cancel := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// Run migrations on startup.
	if err := db.RunMigrations(ctx, database); err != nil {
		return fmt.Errorf("running migrations: %w", err)
	}

	storageSigner, err := walletoperation.NewStorageSigner(cfg.Filecoin.PrivateKey)
	if err != nil {
		return fmt.Errorf("initializing storage signer: %w", err)
	}
	objectCrypt := objectcrypt.NewWithSigner(storageSigner)

	// Initialize Filecoin SDK clients.
	client, err := synapse.NewClient(ctx, synapse.ClientConfig{
		PrivateKey:           cfg.Filecoin.PrivateKey,
		RPCURL:               cfg.Filecoin.RPCURL,
		WithCDN:              cfg.Filecoin.WithCDN,
		AllowPrivateNetworks: cfg.Filecoin.AllowPrivateNetworks,
		Logger:               logger,
	})
	if err != nil {
		return fmt.Errorf("initializing Filecoin SDK: %w", err)
	}
	defer func() { _ = client.Close() }()
	resolvedAddresses := client.ResolvedAddresses()
	// What this node signs for. Destructive storage requests compare it against
	// what a recorded request used, so a changed wallet or network stops them
	// instead of acting on a data set ID that means something else there.
	storageIdentity := sdkstorage.ContextIdentity{
		Payer:        client.Address(),
		ChainID:      sdktypes.ChainID(client.Chain().ChainID()),
		RecordKeeper: resolvedAddresses.FWSS,
	}
	storageClient := synapse.AdaptStorageService(client.Storage(), client.WarmStorage(), storageIdentity)
	walletQuerier := synapse.NewWalletQuerier(client.Payments(), client.Address(), client.Chain(), resolvedAddresses)
	filecoinReadiness := synapse.NewReadinessChecker(
		synapse.ReadinessConfigFromFilecoinConfig(cfg.Filecoin),
		synapse.AdaptReadinessClient(client),
		synapse.WithReadinessLogger(logger),
	)
	observabilityChecker := newObservabilityChecker(cfg, client, logger)
	walletReceiptClient, err := ethclient.DialContext(ctx, cfg.Filecoin.RPCURL)
	if err != nil {
		return fmt.Errorf("creating wallet receipt client: %w", err)
	}
	defer walletReceiptClient.Close()
	storageClient.ConfigureTerminationChain(walletReceiptClient, client.Payments(), resolvedAddresses.USDFC)
	storageClient.ConfigureTerminationRelay(storageSigner, client.WarmStorage())
	walletOperator := synapse.NewWalletOperator(client.Payments(), resolvedAddresses.USDFC,
		walletoperation.NewExecutionIdentity(storageIdentity, resolvedAddresses.Payments, resolvedAddresses.USDFC), walletReceiptClient)
	approvedCatalog, err := synapse.NewApprovedProviderCatalog(walletReceiptClient, client.WarmStorage().ViewAddress())
	if err != nil {
		return fmt.Errorf("configuring approved provider catalog: %w", err)
	}
	if err := storageClient.ConfigureCleanupChain(walletReceiptClient); err != nil {
		return fmt.Errorf("configuring storage cleanup: %w", err)
	}
	commitNonces, err := synapse.NewCommitNonceReader(walletReceiptClient,
		client.WarmStorage().ViewAddress(), client.WarmStorage().PDPVerifierAddress(), storageIdentity.Payer)
	if err != nil {
		return fmt.Errorf("configuring storage confirmation checks: %w", err)
	}
	epochs := synapse.NewChainEpochReader(walletReceiptClient)
	removalChain := synapse.NewRemovalChainReader(client.WarmStorage(), client.Payments(), storageIdentity, epochs)

	runtime, err := app.NewRuntime(ctx, app.RuntimeOptions{
		Config:   cfg,
		Database: database,
		Settings: settingsSvc,
		Filecoin: app.FilecoinServices{
			Market:            client.WarmStorage(),
			ApprovedProviders: approvedCatalog,
			Endorsements:      client.SPRegistry(),
			ChainID:           uint64(client.Chain().ChainID()),
			USDFCAddress:      client.ResolvedAddresses().USDFC.Hex(),
			Storage:           storageClient,
			WalletQuery:       walletQuerier,
			Wallet:            walletOperator,
			Receipts:          walletReceiptClient,
			Readiness:         filecoinReadiness,
			Observability:     observabilityChecker,
			Terminator:        storageClient,
			// The epoch comes from the same node that reports wallet receipts,
			// so replacement adds no new RPC connection.
			Epochs:       epochs,
			CommitNonces: commitNonces,
			RemovalChain: removalChain,
			ObjectCrypt:  objectCrypt,
		},
		ProviderIdentity: admin.NewProviderIdentityResolver(cfg.Filecoin.RPCURL, logger),
		Logger:           logger,
	})
	if err != nil {
		return fmt.Errorf("initializing application runtime: %w", err)
	}
	return runtime.Run(ctx)
}

func runSetupMode(ctx context.Context, cfg *config.Config, settingsSvc *admin.SettingsService, fieldErrs []config.FieldError) error {
	logger := setupLogger(cfg.Logging)
	slog.SetDefault(logger)

	logger.Warn("starting SynapS3 admin setup mode", "validation_errors", len(fieldErrs), "admin_addr", cfg.Admin.Addr)

	ctx, cancel := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	filecoinReadiness := synapse.NewReadinessChecker(
		synapse.ReadinessConfigFromFilecoinConfig(cfg.Filecoin),
		nil,
		synapse.WithReadinessLogger(logger),
	)
	adminSrv := admin.NewSetup(cfg.Admin.Addr, settingsSvc, logger).
		WithFilecoinReadiness(filecoinReadiness)
	if err := adminSrv.WithTrustedProxies(cfg.Admin.TrustedProxies); err != nil {
		return fmt.Errorf("initializing admin trusted proxies: %w", err)
	}
	if err := adminSrv.WithAuthConfig(cfg.Admin.Auth); err != nil {
		return fmt.Errorf("initializing admin auth: %w", err)
	}
	if err := adminSrv.Run(ctx); err != nil {
		return fmt.Errorf("admin setup server error: %w", err)
	}
	return nil
}

func newObservabilityChecker(cfg *config.Config, client *sdk.Client, logger *slog.Logger) observability.RefreshChecker {
	providerHealth := provider.NewHealthChecker(synapse.NewProviderHTTPClient(cfg.Filecoin.Observability.Timeout, cfg.Filecoin.AllowPrivateNetworks))
	return observability.NewChecker(observability.CheckerOptions{
		ProviderSource: observability.NewRegistryProviderSource(provider.NewRegistryService(client.SPRegistry())),
		ProviderHealth: providerHealth.Probe,
		DataSetScanner: observability.NewStorageDataSetScanner(client.Storage()),
		Timeout:        cfg.Filecoin.Observability.Timeout,
		Concurrency:    cfg.Filecoin.Observability.Concurrency,
		Logger:         logger,
	})
}

func shouldStartSetupMode(errs []config.FieldError) bool {
	if len(errs) == 0 {
		return false
	}

	for _, fieldErr := range errs {
		if !setupModeAllowedField(fieldErr.Field) {
			return false
		}
	}
	return true
}

func setupModeAllowedField(field string) bool {
	switch field {
	case "server.port",
		"server.max_connections",
		"server.max_requests",
		"server.read_stall_timeout",
		"server.write_stall_timeout",
		"server.tls.cert_file",
		"server.tls.key_file",
		"s3.region",
		"s3.max_buckets_per_user",
		"cache.dir",
		"cache.max_size_gb",
		"cache.eviction_policy",
		"cache.lru_high_watermark_percent",
		"cache.lru_low_watermark_percent",
		"filecoin.network",
		"filecoin.rpc_url",
		"filecoin.private_key",
		"filecoin.default_copies",
		"filecoin.anchor_provider_tier",
		"filecoin.upload_speed_test.auto_scope",
		"filecoin.upload_speed_test.retest_interval",
		"filecoin.observability.interval",
		"filecoin.observability.timeout",
		"filecoin.observability.concurrency",
		"worker.tasks.concurrency",
		"worker.tasks.poll_interval",
		"worker.tasks.lease_duration",
		"worker.tasks.upload_concurrency",
		"worker.tasks.commit_max_pieces",
		"worker.tasks.commit_max_wait",
		"worker.tasks.commit_max_backlog",
		"worker.tasks.commit_seal_on_cache_pressure",
		"worker.tasks.removal_max_pieces",
		"worker.tasks.removal_max_wait",
		"logging.level",
		"logging.format",
		"logging.s3_access.enabled",
		"logging.s3_access.level":
		return true
	default:
		return false
	}
}

func joinFieldErrors(fieldErrs []config.FieldError) error {
	errs := make([]error, 0, len(fieldErrs))
	for _, fieldErr := range fieldErrs {
		errs = append(errs, fieldErr)
	}
	return errors.Join(errs...)
}

func setupLogger(cfg config.LoggingConfig) *slog.Logger {
	var level slog.Level
	switch cfg.Level {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}

	opts := &slog.HandlerOptions{Level: level, ReplaceAttr: redactLogAttr}

	var handler slog.Handler
	switch cfg.Format {
	case "text":
		handler = slog.NewTextHandler(os.Stdout, opts)
	default:
		handler = slog.NewJSONHandler(os.Stdout, opts)
	}

	return slog.New(handler)
}

func redactLogAttr(_ []string, attr slog.Attr) slog.Attr {
	switch attr.Value.Kind() {
	case slog.KindString:
		attr.Value = slog.StringValue(errtext.Redact(attr.Value.String()))
	case slog.KindAny:
		if err, ok := attr.Value.Any().(error); ok {
			attr.Value = slog.StringValue(errtext.Format(err))
		}
	}
	return attr
}
