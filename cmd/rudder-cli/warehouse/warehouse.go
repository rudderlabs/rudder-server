package warehouse

import (
	"fmt"
	"os"

	"github.com/fatih/color"
	"github.com/olekukonko/tablewriter"
	"github.com/olekukonko/tablewriter/renderer"
	"github.com/olekukonko/tablewriter/tw"
	"github.com/urfave/cli/v2"

	"github.com/rudderlabs/rudder-server/cmd/rudder-cli/client"
)

type QueryResult struct {
	Columns []string
	Values  [][]string
}

type QueryInput struct {
	DestID       string
	SourceID     string
	SQLStatement string
}

type ConfigurationTestInput struct {
	DestID string
}

type ConfigurationTestOutput struct {
	Valid bool
	Error string
}

func Query(c *cli.Context) (err error) {
	reply := QueryResult{}

	sqlStmt := c.String("sql")
	if c.IsSet("file") {
		var content []byte
		content, err = os.ReadFile(c.String("file"))
		if err != nil {
			return err
		}
		sqlStmt = string(content)
	}
	if sqlStmt == "" {
		return fmt.Errorf("no SQL statement provided")
	}

	input := QueryInput{
		DestID:       c.String("dest"),
		SourceID:     c.String("source"),
		SQLStatement: sqlStmt,
	}
	err = client.GetUDSClient().Call("Warehouse.Query", input, &reply)
	if err != nil {
		return err
	}

	// Only the header is coloured (bold on cyan); rows, borders and separators are reset to the terminal default.
	plain := renderer.Tint{FG: renderer.Colors{color.Reset}}
	table := tablewriter.NewTable(os.Stdout,
		tablewriter.WithRenderer(renderer.NewColorized(renderer.ColorizedConfig{
			Header:    renderer.Tint{FG: renderer.Colors{color.Bold}, BG: renderer.Colors{color.BgCyan}},
			Column:    plain,
			Border:    plain,
			Separator: plain,
		})),
		tablewriter.WithHeaderAutoFormat(tw.Off),
	)
	table.Header(reply.Columns)

	for _, v := range reply.Values {
		if err = table.Append(v); err != nil {
			return err
		}
	}
	return table.Render()
}

func ConfigurationTest(c *cli.Context) (err error) {
	reply := ConfigurationTestOutput{}

	input := ConfigurationTestInput{
		DestID: c.String("dest"),
	}

	err = client.GetUDSClient().Call("Warehouse.ConfigurationTest", input, &reply)
	if err != nil {
		return err
	}

	if reply.Valid {
		fmt.Printf("Successfully validated destID: %s \n", input.DestID)
	} else {
		fmt.Printf("Failed validation for destID: %s with err: %s \n", input.DestID, reply.Error)
	}
	return err
}
