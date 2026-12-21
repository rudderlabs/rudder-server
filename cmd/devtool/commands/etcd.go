package commands

import (
	"fmt"
	"strings"

	"github.com/alexeyco/simpletable"
	"github.com/urfave/cli/v2"
	etcd "go.etcd.io/etcd/client/v3"

	"github.com/rudderlabs/rudder-go-kit/config"
)

var DefaultList []*cli.Command

func init() {
	DefaultList = append(DefaultList, ETCD())
}

func ETCD() *cli.Command {
	c := &cli.Command{
		Name:  "etcd",
		Usage: "interact with etcd",
		Subcommands: []*cli.Command{
			{
				Name:   "list",
				Usage:  "list all key-values in etcd",
				Action: List,
			},
		},
	}

	return c
}

func List(c *cli.Context) error {
	endpoints := strings.Split(config.GetStringVar("127.0.0.1:2379", "ETCD_HOSTS"), `,`)
	etcdClient, err := etcd.New(etcd.Config{
		Endpoints: endpoints,
		Context:   c.Context,
	})
	if err != nil {
		return err
	}

	resp, err := etcdClient.Get(c.Context, "", etcd.WithFromKey(), etcd.WithSort(etcd.SortByKey, etcd.SortAscend))
	if err != nil {
		return err
	}

	table := simpletable.New()
	table.Header = &simpletable.Header{
		Cells: []*simpletable.Cell{
			{Align: simpletable.AlignCenter, Text: "Key"},
			{Align: simpletable.AlignCenter, Text: "Value"},
		},
	}

	for _, kv := range resp.Kvs {
		r := []*simpletable.Cell{
			{Align: simpletable.AlignLeft, Text: fmt.Sprintf("%q", kv.Key)},
			{Align: simpletable.AlignLeft, Text: string(kv.Value)},
		}

		table.Body.Cells = append(table.Body.Cells, r)
	}

	table.SetStyle(simpletable.StyleCompactLite)
	fmt.Println(table.String())

	return nil
}
