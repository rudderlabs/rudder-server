package partitionmigration_test

import (
	"bytes"
	"io"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pkg/sftp"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ssh"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/testhelper/docker/resource/sshserver"
)

const (
	sftpUser     = "rudder"
	sftpPassword = "password"
)

type sftpClient struct {
	ssh  *ssh.Client
	sftp *sftp.Client
}

// newSFTPClient connects to the SFTP server as the destination does
func newSFTPClient(t *testing.T, server *sshserver.Resource) *sftpClient {
	conn, err := ssh.Dial("tcp", "localhost:"+strconv.Itoa(server.Port), &ssh.ClientConfig{
		User:            sftpUser,
		Auth:            []ssh.AuthMethod{ssh.Password(sftpPassword)},
		HostKeyCallback: ssh.InsecureIgnoreHostKey(), // #nosec G106 -- test server
	})
	require.NoError(t, err)
	client, err := sftp.NewClient(conn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(); _ = conn.Close() })
	return &sftpClient{ssh: conn, sftp: client}
}

type sftpFile struct {
	prefix     string    // the path that the worker of a node numbers its files after
	uploadedAt time.Time // the modification time of the file, which its upload sets when it finishes
	events     []sftpEvent
}

type sftpEvent struct {
	user  string
	index int
}

// readSFTPFiles reads back the JSON files that an SFTP destination uploaded to dir, in upload order. The order comes
// from the modification times of the files in nanoseconds, which SFTP itself doesn't carry, so they are read with stat.
func readSFTPFiles(t *testing.T, client *sftpClient, dir string) []sftpFile {
	session, err := client.ssh.NewSession()
	require.NoError(t, err)
	defer func() { _ = session.Close() }()
	var out bytes.Buffer
	session.Stdout = &out
	if err := session.Run("stat -c '%.Y %n' " + dir + "/*.json"); err != nil {
		return nil // no files yet
	}
	var files []sftpFile
	for line := range strings.Lines(out.String()) {
		modTime, name, _ := strings.Cut(strings.TrimSpace(line), " ")
		seconds, nanoseconds, _ := strings.Cut(modTime, ".")
		sec, err := strconv.ParseInt(seconds, 10, 64)
		require.NoError(t, err, line)
		nsec, err := strconv.ParseInt(nanoseconds, 10, 64)
		require.NoError(t, err, line)
		prefix, _, _ := strings.Cut(path.Base(name), "_")
		files = append(files, sftpFile{
			prefix:     prefix,
			uploadedAt: time.Unix(sec, nsec),
			events:     readSFTPEvents(t, client, name),
		})
	}
	slices.SortFunc(files, func(a, b sftpFile) int { return a.uploadedAt.Compare(b.uploadedAt) })
	return files
}

func readSFTPEvents(t *testing.T, client *sftpClient, name string) []sftpEvent {
	r, err := client.sftp.Open(name)
	require.NoError(t, err)
	defer func() { _ = r.Close() }()
	content, err := io.ReadAll(r)
	require.NoError(t, err)
	var records []struct {
		Message struct {
			UserID     string `json:"userId"`
			EventIndex int    `json:"eventIndex"`
		} `json:"message"`
	}
	require.NoError(t, jsonrs.Unmarshal(content, &records), name)
	events := make([]sftpEvent, len(records))
	for i, record := range records {
		events[i] = sftpEvent{user: record.Message.UserID, index: record.Message.EventIndex}
	}
	return events
}

// sftpEventIndexes returns the event indexes of each user, in the order of the files and of the events in them
func sftpEventIndexes(files []sftpFile) map[string][]int {
	byUser := map[string][]int{}
	for _, f := range files {
		for _, e := range f.events {
			byUser[e.user] = append(byUser[e.user], e.index)
		}
	}
	return byUser
}

// sftpFullUploads counts the files that a node uploaded within interval of its previous one. Without a backlog, a
// batch goes out once it is interval old, so such files went out full, with more jobs waiting.
func sftpFullUploads(files []sftpFile, interval time.Duration) int {
	var count int
	last := map[string]time.Time{}
	for _, f := range files {
		if previous, ok := last[f.prefix]; ok && f.uploadedAt.Sub(previous) < interval {
			count++
		}
		last[f.prefix] = f.uploadedAt
	}
	return count
}
