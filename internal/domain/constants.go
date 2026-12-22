package domain

const (
	EnvHome             = "PERILEA_HOME"
	EnvRunID            = "PERILEA_RUN_ID"
	EnvRunName          = "PERILEA_RUN_NAME"
	EnvOutputDir        = "PERILEA_OUTPUT_DIR"
	EnvDataDir          = "PERILEA_DATA_DIR"
	EnvWeightsDir       = "PERILEA_WEIGHTS_DIR"
	EnvUpstreamManifest = "PERILEA_UPSTREAM_MANIFEST"
	EnvRefPrefix        = "PERILEA_REF_"
	EnvDataPrefix       = "PERILEA_DATA_"
)

const (
	DefaultMaxUntrackedFileBytes  = 10 << 20
	DefaultMaxUntrackedTotalBytes = 50 << 20
	DefaultSmokePriority          = 100
	DefaultRunPriority            = 0
	DefaultMinRAMAvailMiB         = 3072
)
