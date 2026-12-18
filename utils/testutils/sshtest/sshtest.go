// Package sshtest runs an SSH bastion inside the test process, so a driver's SSH tunnel reaches a test container over real SSH.
package sshtest

import (
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"testing"

	"golang.org/x/crypto/ssh"

	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

const (
	username = "olake"
	password = "olake-bastion"
)

// PrivateHost and PrivateIP reach testhandler.Host from the bastion alone, so a connection to either came through the tunnel.
const (
	PrivateHost = "database.olake.test"
	PrivateIP   = "192.0.2.1"
)

// Bastion starts an SSH server on a free local port that forwards each direct-tcpip channel to the address it names,
// and returns the ssh_config that logs in to it. The server and its connections close when the test ends.
func Bastion(t testing.TB) *utils.SSHConfig {
	t.Helper()
	_, hostKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("sshtest: %s", err)
	}
	signer, err := ssh.NewSignerFromKey(hostKey)
	if err != nil {
		t.Fatalf("sshtest: %s", err)
	}
	config := &ssh.ServerConfig{
		PasswordCallback: func(meta ssh.ConnMetadata, given []byte) (*ssh.Permissions, error) {
			if meta.User() == username && string(given) == password {
				return &ssh.Permissions{}, nil
			}
			return nil, fmt.Errorf("wrong password for %s", meta.User())
		},
	}
	config.AddHostKey(signer)
	listener, err := net.Listen("tcp", net.JoinHostPort(testhandler.Host, "0"))
	if err != nil {
		t.Fatalf("sshtest: %s", err)
	}

	var conns []net.Conn
	var accepting sync.WaitGroup
	t.Cleanup(func() {
		_ = listener.Close()
		accepting.Wait()
		for _, conn := range conns {
			_ = conn.Close()
		}
	})
	accepting.Go(func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			conns = append(conns, conn)
			go serve(conn, config)
		}
	})
	return &utils.SSHConfig{
		Host:     testhandler.Host,
		Port:     listener.Addr().(*net.TCPAddr).Port,
		Username: username,
		Password: password,
	}
}

// serve runs one client's SSH connection, which may open any number of forwarding channels.
func serve(conn net.Conn, config *ssh.ServerConfig) {
	server, channels, requests, err := ssh.NewServerConn(conn, config)
	if err != nil {
		_ = conn.Close()
		return
	}
	defer server.Close()
	go ssh.DiscardRequests(requests)
	for channel := range channels {
		if channel.ChannelType() != "direct-tcpip" {
			_ = channel.Reject(ssh.UnknownChannelType, "the bastion only forwards ports")
			continue
		}
		go forward(channel)
	}
}

// forward connects a direct-tcpip channel to the host and port its opener names (RFC 4254 7.2).
func forward(newChannel ssh.NewChannel) {
	var target struct {
		Host       string
		Port       uint32
		OriginHost string
		OriginPort uint32
	}
	if err := ssh.Unmarshal(newChannel.ExtraData(), &target); err != nil {
		_ = newChannel.Reject(ssh.ConnectionFailed, err.Error())
		return
	}
	if target.Host == PrivateHost || target.Host == PrivateIP {
		target.Host = testhandler.Host
	}
	upstream, err := net.Dial("tcp", net.JoinHostPort(target.Host, strconv.FormatUint(uint64(target.Port), 10)))
	if err != nil {
		_ = newChannel.Reject(ssh.ConnectionFailed, err.Error())
		return
	}
	channel, requests, err := newChannel.Accept()
	if err != nil {
		_ = upstream.Close()
		return
	}
	go ssh.DiscardRequests(requests)
	done := make(chan struct{}, 2)
	go func() {
		_, _ = io.Copy(channel, upstream)
		done <- struct{}{}
	}()
	go func() {
		_, _ = io.Copy(upstream, channel)
		done <- struct{}{}
	}()
	<-done
	_ = channel.Close()
	_ = upstream.Close()
}
