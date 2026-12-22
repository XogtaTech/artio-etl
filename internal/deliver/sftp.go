package deliver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"

	"github.com/xogtatech/artio-etl/internal/contract"
)

// sftpStore is a directory on an SFTP server.
//
// The server's host key is always verified, against the connection's
// known_hosts property: a delivery of clear values to a host that could not
// prove which host it is would be a delivery to whoever answered.
type sftpStore struct {
	ssh  *ssh.Client
	c    *sftp.Client
	base string
	// fsync says the server offers fsync@openssh.com, so a staged file is
	// synced before it is renamed.
	fsync bool
}

const sftpDialTimeout = 30 * time.Second

func openSFTP(ctx context.Context, conn contract.Connection) (*sftpStore, error) {
	u, err := url.Parse(strings.TrimSpace(conn.URL))
	if err != nil || u.Scheme != "sftp" || u.Host == "" {
		// The URL may hold a password; it is never quoted.
		return nil, refused("an sftp connection's url is sftp://user@host:port/base/dir")
	}
	user := u.User.Username()
	if user == "" {
		user = conn.Properties["user"]
	}
	if user == "" {
		return nil, refused("an sftp connection names its user, in the url or properties.user")
	}
	host := u.Host
	if u.Port() == "" {
		host = net.JoinHostPort(u.Hostname(), "22")
	}
	base := u.Path
	if base == "" {
		base = "."
	}

	var auth []ssh.AuthMethod
	if pem := conn.Properties["private_key"]; strings.TrimSpace(pem) != "" {
		var signer ssh.Signer
		if pass := conn.Properties["private_key_passphrase"]; pass != "" {
			signer, err = ssh.ParsePrivateKeyWithPassphrase([]byte(pem), []byte(pass))
		} else {
			signer, err = ssh.ParsePrivateKey([]byte(pem))
		}
		if err != nil {
			return nil, refused("the sftp connection's private_key does not parse as a PEM private key")
		}
		auth = append(auth, ssh.PublicKeys(signer))
	}
	pass := conn.Properties["password"]
	if p, ok := u.User.Password(); ok && pass == "" {
		pass = p
	}
	if pass != "" {
		auth = append(auth, ssh.Password(pass))
	}
	if len(auth) == 0 {
		return nil, refused("an sftp connection needs a password or a private_key (properties or propertiesRef)")
	}

	hostKey, algorithms, err := hostKeyCheck(conn.Properties["known_hosts"], host)
	if err != nil {
		return nil, err
	}
	cfg := &ssh.ClientConfig{
		User: user, Auth: auth, HostKeyCallback: hostKey, HostKeyAlgorithms: algorithms,
		Timeout: sftpDialTimeout,
	}
	dctx, cancel := context.WithTimeout(ctx, sftpDialTimeout)
	defer cancel()
	raw, err := (&net.Dialer{}).DialContext(dctx, "tcp", host)
	if err != nil {
		return nil, failed("the sftp server could not be reached: %v", dialReason(err))
	}
	_ = raw.SetDeadline(time.Now().Add(sftpDialTimeout))
	sc, chans, reqs, err := ssh.NewClientConn(raw, host, cfg)
	if err != nil {
		raw.Close()
		var ke *knownhosts.KeyError
		if errors.As(err, &ke) || strings.Contains(err.Error(), "knownhosts: key") {
			if ke != nil && len(ke.Want) > 0 || strings.Contains(err.Error(), "key mismatch") {
				return nil, refused("the sftp server's host key does not match known_hosts; nothing was sent")
			}
			return nil, refused("the sftp server's host is not in known_hosts; nothing was sent")
		}
		return nil, failed("the ssh handshake failed: %v", err)
	}
	_ = raw.SetDeadline(time.Time{})
	client := ssh.NewClient(sc, chans, reqs)
	c, err := sftp.NewClient(client, sftp.UseConcurrentWrites(true))
	if err != nil {
		client.Close()
		return nil, failed("starting the sftp subsystem failed: %v", err)
	}
	s := &sftpStore{ssh: client, c: c, base: base}
	if data, ok := c.HasExtension("fsync@openssh.com"); ok && data == "1" {
		s.fsync = true
	}
	if info, err := c.Stat(base); err != nil || !info.IsDir() {
		s.close()
		return nil, refused("the sftp connection's base directory %s is not a directory on the server", base)
	}
	return s, nil
}

func dialReason(err error) string {
	var op *net.OpError
	if errors.As(err, &op) && op.Err != nil {
		return op.Err.Error()
	}
	return err.Error()
}

// hostKeyCheck builds the host key callback from a known_hosts file's
// content, and the host key algorithms known_hosts holds for host, so the
// server is asked for a key that can be checked rather than whichever it
// prefers.
func hostKeyCheck(content, host string) (ssh.HostKeyCallback, []string, error) {
	if strings.TrimSpace(content) == "" {
		return nil, nil, refused("an sftp connection needs known_hosts (the content of a known_hosts file holding the server's key); host keys are always verified")
	}
	f, err := os.CreateTemp("", "artio-known-hosts-*")
	if err != nil {
		return nil, nil, failed("staging known_hosts failed: %v", err)
	}
	name := f.Name()
	defer os.Remove(name)
	_, werr := io.WriteString(f, content)
	cerr := f.Close()
	if werr != nil || cerr != nil {
		return nil, nil, failed("staging known_hosts failed")
	}
	cb, err := knownhosts.New(name)
	if err != nil {
		return nil, nil, refused("known_hosts does not parse: %v", err)
	}
	// Asking the callback about a key it cannot hold lists the keys it does
	// hold for the host.
	var algorithms []string
	addr, _ := net.ResolveTCPAddr("tcp", host)
	if addr == nil {
		addr = &net.TCPAddr{}
	}
	var ke *knownhosts.KeyError
	if err := cb(host, addr, probeKey{}); errors.As(err, &ke) {
		seen := map[string]bool{}
		for _, k := range ke.Want {
			for _, a := range algorithmsFor(k.Key.Type()) {
				if !seen[a] {
					seen[a] = true
					algorithms = append(algorithms, a)
				}
			}
		}
	}
	return cb, algorithms, nil
}

func algorithmsFor(keyType string) []string {
	if keyType == ssh.KeyAlgoRSA {
		return []string{ssh.KeyAlgoRSASHA512, ssh.KeyAlgoRSASHA256, ssh.KeyAlgoRSA}
	}
	return []string{keyType}
}

// probeKey is a public key no known_hosts line holds.
type probeKey struct{}

func (probeKey) Type() string                        { return "artio-probe" }
func (probeKey) Marshal() []byte                     { return []byte("artio-probe") }
func (probeKey) Verify([]byte, *ssh.Signature) error { return fmt.Errorf("probe") }

func (s *sftpStore) describe() string { return "sftp" }

func (s *sftpStore) exists(p string) (bool, error) {
	_, err := s.c.Lstat(p)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	var se *sftp.StatusError
	if errors.As(err, &se) && se.FxCode() == sftp.ErrSSHFxNoSuchFile {
		return false, nil
	}
	return false, err
}

func (s *sftpStore) mkdirAll(dir string) error {
	if dir == "." || dir == "/" {
		return nil
	}
	return s.c.MkdirAll(dir)
}

func (s *sftpStore) createExclusive(p string, perm os.FileMode) (io.WriteCloser, error) {
	f, err := s.c.OpenFile(p, os.O_WRONLY|os.O_CREATE|os.O_EXCL)
	if err != nil {
		if ok, _ := s.exists(p); ok {
			return nil, fs.ErrExist
		}
		return nil, err
	}
	if err := f.Chmod(perm); err != nil {
		f.Close()
		_ = s.c.Remove(p)
		return nil, err
	}
	return &sftpFile{f: f, fsync: s.fsync}, nil
}

type sftpFile struct {
	f     *sftp.File
	fsync bool
}

func (f *sftpFile) Write(p []byte) (int, error) { return f.f.Write(p) }

func (f *sftpFile) Close() error {
	var serr error
	if f.fsync {
		serr = f.f.Sync()
	}
	cerr := f.f.Close()
	if serr != nil {
		return serr
	}
	return cerr
}

// renameReplace uses posix-rename@openssh.com, which replaces the target
// atomically; plain SFTP rename refuses an existing target.
func (s *sftpStore) renameReplace(from, to string) error {
	if _, ok := s.c.HasExtension("posix-rename@openssh.com"); !ok {
		return fmt.Errorf("the server does not offer posix-rename@openssh.com, which replace needs to swap the file atomically")
	}
	return s.c.PosixRename(from, to)
}

// renameNoClobber is SFTP's own rename, which (SFTP v3 as OpenSSH serves
// it) fails when the target exists rather than replacing it.
func (s *sftpStore) renameNoClobber(from, to string) error {
	err := s.c.Rename(from, to)
	if err == nil {
		return nil
	}
	if ok, _ := s.exists(to); ok {
		return fs.ErrExist
	}
	return err
}

func (s *sftpStore) remove(p string) error { return s.c.Remove(p) }

func (s *sftpStore) open(p string) (io.ReadCloser, error) {
	info, err := s.c.Lstat(p)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("the name is not a regular file")
	}
	return s.c.Open(p)
}

func (s *sftpStore) close() error {
	if s.c != nil {
		s.c.Close()
	}
	if s.ssh != nil {
		return s.ssh.Close()
	}
	return nil
}
