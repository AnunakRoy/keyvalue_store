package commands

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"logkv-store/cli/output"
	servertypes "logkv-store/types"
	"github.com/spf13/cobra"
)

// NewCompactCommand creates a new compact command
func NewCompactCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "compact",
		Short: "Trigger database compaction to reclaim disk space",
		Long: `Triggers compaction on the database, which merges inactive segments,
removes stale data and tombstones, and reclaims disk space.

This operation may take some time depending on the database size.
During compaction, the database is locked and write operations are blocked.`,
		Run: func(cmd *cobra.Command, args []string) {
			addr := os.Getenv("LOGKV_ADDR")
			if addr == "" {
				addr = "http://localhost:8080"
			}

			output.Info("Starting compaction process...")
			output.Info(fmt.Sprintf("Connecting to server at %s", addr))

			client := &http.Client{Timeout: 60 * time.Second} // Longer timeout for compaction
			resp, err := client.Post(fmt.Sprintf("%s/v1/compact", addr), "application/json", nil)
			if err != nil {
				output.Error(fmt.Sprintf("Failed to connect to server at %s\n %v", addr, err))
				return
			}
			defer resp.Body.Close()

			if resp.StatusCode != http.StatusOK {
				output.Error(fmt.Sprintf("Server error: %s", resp.Status))
				return
			}

			var out servertypes.CompactResponse
			if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
				output.Error(fmt.Sprintf("Invalid response: %v", err))
				return
			}

			if !out.Success {
				if out.Message != "" {
					output.Error(out.Message)
				} else {
					output.Error("Compaction failed")
				}
				return
			}

			// Display compaction results
			output.Success("Compaction completed successfully")
			fmt.Println()
			output.Info("Compaction Statistics")
			fmt.Println(strings.Repeat("-", 50))
			
			if out.Stats != nil {
				stats := out.Stats
				
				fmt.Printf("Duration: %v\n", stats["duration"])
				fmt.Println()
				
				fmt.Println("Before Compaction:")
				fmt.Printf("  Segments:             %v\n", stats["segmentsBeforeCompaction"])
				fmt.Printf("  Total Entries Scanned: %v\n", stats["totalEntriesScanned"])
				fmt.Printf("  Total Bytes Scanned:   %v bytes\n", stats["totalBytesScanned"])
				fmt.Println()
				
				fmt.Println("Stale Data Removed:")
				fmt.Printf("  Stale Entries: %v\n", stats["staleEntriesFound"])
				fmt.Printf("  Stale Bytes:   %v bytes\n", stats["staleBytesFound"])
				fmt.Println()
				
				fmt.Println("After Compaction:")
				fmt.Printf("  Segments:          %v\n", stats["segmentsAfterCompaction"])
				fmt.Printf("  Live Entries Kept: %v\n", stats["liveEntriesKept"])
				fmt.Printf("  Live Bytes Kept:   %v bytes\n", stats["liveBytesKept"])
				fmt.Printf("  Segments Deleted:  %v\n", stats["segmentsDeleted"])
				fmt.Println()
				
				fmt.Println("Space Savings:")
				fmt.Printf("  Bytes Saved:          %v bytes\n", stats["bytesSaved"])
				fmt.Printf("  Fragmentation Ratio:  %.2f%%\n", stats["fragmentationRatio"])
				fmt.Printf("  Space Saved:          %.2f%%\n", stats["spaceSavedPercent"])
			}

			if out.Message != "" {
				fmt.Println()
				output.Info(out.Message)
			}
		},
	}
}
