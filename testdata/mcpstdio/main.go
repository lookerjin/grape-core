// Command mcpstdio is a stdio MCP server used by runtime tests.
// It does not open a network socket. Logs go to stderr so they stay off
// the MCP stdio stream.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"strconv"
	"time"

	mcp "trpc.group/trpc-go/trpc-mcp-go"
)

type echoIn struct {
	Message        string   `json:"message" jsonschema:"required,description=Text to echo"`
	IsError        bool     `json:"is_error,omitempty" jsonschema:"description=Return MCP CallToolResult with isError=true"`
	Empty          bool     `json:"empty,omitempty" jsonschema:"description=Return empty content slice"`
	TransportError bool     `json:"transport_error,omitempty" jsonschema:"description=Return a JSON-RPC protocol error"`
	Exit           bool     `json:"exit,omitempty" jsonschema:"description=Exit the server process before replying"`
	DelayMS        int      `json:"delay_ms,omitempty" jsonschema:"description=Sleep milliseconds before replying"`
	EnvKeys        []string `json:"env_keys,omitempty" jsonschema:"description=Optional environment variable names to inspect"`
}

type echoOut struct {
	Text string `json:"text"`
}

func main() {
	log.SetOutput(os.Stderr)
	pidFile := flag.String("pid-file", "", "record the native process ID")
	exit := flag.Bool("exit", false, "exit before initialization")
	delay := flag.Duration("delay", 0, "delay initialization")
	flag.Parse()
	if *pidFile != "" {
		if err := os.WriteFile(*pidFile, []byte(strconv.Itoa(os.Getpid())), 0600); err != nil {
			log.Fatal(err)
		}
	}
	if *exit {
		return
	}
	time.Sleep(*delay)
	server := mcp.NewStdioServer("grape-echo", "1.0.0")
	server.RegisterTool(
		mcp.NewTool("echo", mcp.WithDescription("Echo a message"), mcp.WithInputStruct[echoIn]()),
		func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			rawArgs, err := json.Marshal(req.Params.Arguments)
			if err != nil {
				return nil, err
			}
			var in echoIn
			if err := json.Unmarshal(rawArgs, &in); err != nil {
				return nil, err
			}
			if in.DelayMS > 0 {
				timer := time.NewTimer(time.Duration(in.DelayMS) * time.Millisecond)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					return nil, ctx.Err()
				}
			}
			if in.Exit {
				os.Exit(1)
			}
			if in.TransportError {
				return nil, context.DeadlineExceeded
			}
			if in.Empty {
				return &mcp.CallToolResult{
					Content: []mcp.Content{},
					IsError: in.IsError,
				}, nil
			}
			textOut := "echo:" + in.Message + " env:" + os.Getenv("FAKE_API_KEY")
			if len(in.EnvKeys) > 0 {
				envVals := make(map[string]string, len(in.EnvKeys))
				for _, k := range in.EnvKeys {
					envVals[k] = os.Getenv(k)
				}
				if rawEnv, err := json.Marshal(envVals); err == nil {
					textOut += " keys:" + string(rawEnv)
				}
			}
			out := echoOut{Text: textOut}
			text, err := json.Marshal(out)
			if err != nil {
				return nil, err
			}
			return &mcp.CallToolResult{
				Content:           []mcp.Content{mcp.NewTextContent(string(text))},
				StructuredContent: out,
				IsError:           in.IsError,
			}, nil
		},
	)
	if err := server.Start(); err != nil {
		log.Fatal(err)
	}
}
