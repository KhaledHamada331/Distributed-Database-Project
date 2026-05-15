package logger

import (
	"fmt"
	"log"
	"os"
	"time"
)

const (
	colorReset  = "\033[0m"
	colorRed    = "\033[31m"
	colorGreen  = "\033[32m"
	colorYellow = "\033[33m"
	colorCyan   = "\033[36m"
	colorPurple = "\033[35m"
)

var std = log.New(os.Stdout, "", 0)

func ts() string { return time.Now().Format("2006-01-02 15:04:05.000") }

// Info logs an informational message.
func Info(component, format string, args ...interface{}) {
	std.Printf("%s[%s]%s %s[INFO ]%s [%-8s] %s",
		colorCyan, ts(), colorReset, colorGreen, colorReset, component, fmt.Sprintf(format, args...))
}

// Warn logs a warning message.
func Warn(component, format string, args ...interface{}) {
	std.Printf("%s[%s]%s %s[WARN ]%s [%-8s] %s",
		colorCyan, ts(), colorReset, colorYellow, colorReset, component, fmt.Sprintf(format, args...))
}

// Error logs an error message.
func Error(component, format string, args ...interface{}) {
	std.Printf("%s[%s]%s %s[ERROR]%s [%-8s] %s",
		colorCyan, ts(), colorReset, colorRed, colorReset, component, fmt.Sprintf(format, args...))
}

// Fatal logs a fatal message and exits.
func Fatal(component, format string, args ...interface{}) {
	std.Printf("%s[%s]%s %s[FATAL]%s [%-8s] %s",
		colorCyan, ts(), colorReset, colorRed, colorReset, component, fmt.Sprintf(format, args...))
	os.Exit(1)
}

// Event logs a named system event (e.g. REPLICATE, FAILOVER, SHARD).
func Event(component, event, format string, args ...interface{}) {
	std.Printf("%s[%s]%s %s[%-7s]%s [%-8s] %s",
		colorCyan, ts(), colorReset, colorPurple, event, colorReset, component, fmt.Sprintf(format, args...))
}
