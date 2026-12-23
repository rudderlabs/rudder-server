package app

import "flag"

// Options contains application's initialisation options
type Options struct {
	ClearDB         bool
	Cpuprofile      string
	Memprofile      string
	VersionFlag     bool
	EnterpriseToken string
}

// LoadOptions loads application's initialisation options based on command line flags
func LoadOptions(args []string) *Options {
	flagSet := flag.NewFlagSet(args[0], flag.ExitOnError)
	// Parse command line options
	clearDB := flagSet.Bool("cleardb", false, "a bool")
	cpuprofile := flagSet.String("cpuprofile", "", "write cpu profile to `file`")
	memprofile := flagSet.String("memprofile", "", "write memory profile to `file`")
	versionFlag := flagSet.Bool("v", false, "Print the current version and exit")

	// Ignore errors; flagSet is set for ExitOnError.
	_ = flagSet.Parse(args[1:])

	return &Options{
		ClearDB:     *clearDB,
		Cpuprofile:  *cpuprofile,
		Memprofile:  *memprofile,
		VersionFlag: *versionFlag,
	}
}
