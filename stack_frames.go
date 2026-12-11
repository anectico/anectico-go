package anectico

import (
	"bytes"
	"encoding/json"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"unicode/utf8"
)

const stacktraceFramesAttributeKey = "exception.stacktrace_frames"

const maxStacktraceFramesBytes = 32 << 10

const sdkModulePath = "go.anectico.com/sdk"

type wireStackFrame struct {
	Filename string `json:"filename"`
	Function string `json:"function"`
	Lineno   int    `json:"lineno"`
	Colno    int    `json:"colno"`
	InApp    bool   `json:"in_app"`
}

var goBuild = sync.OnceValue(func() (b struct{ mainPath, goroot string }) {
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Path != "command-line-arguments" {
		b.mainPath = info.Main.Path
	}
	//nolint:staticcheck // SA1019: GOROOT is the recorded build root, used only to classify frames; "" is handled.
	if root := runtime.GOROOT(); root != "" {
		b.goroot = strings.TrimSuffix(strings.ReplaceAll(root, `\`, "/"), "/") + "/"
	}
	return b
})

func stacktraceFramesJSON(pcs []uintptr) string {
	if len(pcs) == 0 {
		return ""
	}
	var buf bytes.Buffer
	buf.WriteByte('[')
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	count := 0
	frames := runtime.CallersFrames(pcs)
	for {
		frame, more := frames.Next()
		if frame.File != "" && utf8.ValidString(frame.File) && utf8.ValidString(frame.Function) {
			mark := buf.Len()
			if count > 0 {
				buf.WriteByte(',')
			}
			if enc.Encode(wireStackFrame{
				Filename: frame.File,
				Function: frame.Function,
				Lineno:   frame.Line,
				InApp:    frameInApp(frame.Function, frame.File),
			}) != nil || buf.Len()+1 > maxStacktraceFramesBytes {
				buf.Truncate(mark)
				break
			}
			buf.Truncate(buf.Len() - 1)
			count++
		}
		if !more {
			break
		}
	}
	if count == 0 {
		return ""
	}
	buf.WriteByte(']')
	return buf.String()
}

func frameInApp(function, file string) bool {
	pkg := extractPackage(function)
	if pkg == sdkModulePath || strings.HasPrefix(pkg, sdkModulePath+"/") {
		return false
	}
	file = strings.ReplaceAll(file, `\`, "/")
	if strings.Contains(file, "/pkg/mod/") || strings.Contains(file, "/vendor/") {
		return false
	}
	for seg := range strings.SplitSeq(file, "/") {
		if at := strings.LastIndex(seg, "@v"); at > 0 {
			return false
		}
	}
	build := goBuild()
	if build.goroot != "" && strings.HasPrefix(file, build.goroot) {
		return false
	}
	if build.mainPath != "" && (pkg == build.mainPath || strings.HasPrefix(pkg, build.mainPath+"/")) {
		return true
	}
	first, _, _ := strings.Cut(pkg, "/")
	return pkg == "main" || strings.Contains(first, ".")
}

func extractPackage(functionName string) string {
	if functionName == "" {
		return ""
	}

	lastDot := strings.LastIndex(functionName, ".")
	if lastDot == -1 {
		return functionName
	}

	pkg := functionName[:lastDot]

	if idx := strings.Index(pkg, ".("); idx != -1 {
		pkg = pkg[:idx]
	}

	return pkg
}
