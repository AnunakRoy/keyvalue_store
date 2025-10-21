package commands

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"time"

	"logkv-store/cli/output"
	servertypes "logkv-store/types"
	"github.com/spf13/cobra"
)

// NewLogsCommand creates a new logs command to regenerate visual logs
func NewLogsCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "logs",
		Short: "Regenerate visual logs for all segments",
		Long: `Regenerates visual logs for all existing segments.
This is useful if you want to see readable logs for segments 
that were created before visual logging was enabled.`,
		Run: func(cmd *cobra.Command, args []string) {
			addr := os.Getenv("LOGKV_ADDR")
			if addr == "" {
				addr = "http://localhost:8080"
			}

			output.Info("Regenerating visual logs...")
			output.Info(fmt.Sprintf("Connecting to server at %s", addr))

			client := &http.Client{Timeout: 30 * time.Second}
			resp, err := client.Post(fmt.Sprintf("%s/v1/logs/regenerate", addr), "application/json", nil)
			if err != nil {
				output.Error(fmt.Sprintf("Failed to connect to server at %s\n %v", addr, err))
				return
			}
			defer resp.Body.Close()

			if resp.StatusCode != http.StatusOK {
				output.Error(fmt.Sprintf("Server error: %s", resp.Status))
				return
			}

			var out servertypes.BaseResponse
			if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
				output.Error(fmt.Sprintf("Invalid response: %v", err))
				return
			}

			if !out.Success {
				if out.Message != "" {
					output.Error(out.Message)
				} else {
					output.Error("Failed to regenerate logs")
				}
				return
			}

			output.Success("Visual logs regenerated successfully")
			fmt.Println()
			output.Info("Check data/logs/ directory for readable segment logs")
			fmt.Println()
			output.Info("Available log files:")
			fmt.Println("  - segment_N.log      Detailed entries for each segment")
			fmt.Println("  - overview.log       Database overview")
			fmt.Println("  - compaction_*.log   Compaction history")

			if out.Message != "" {
				fmt.Println()
				output.Info(out.Message)
			}
		},
	}
}
