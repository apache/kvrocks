/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package tls

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/apache/kvrocks/tests/gocase/util"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestTLS(t *testing.T) {
	if !util.TLSEnable() {
		t.Skip("TLS tests run only if tls enabled.")
	}

	ctx := context.Background()

	srv := util.StartTLSServer(t, map[string]string{})
	defer srv.Close()

	defaultTLSConfig, err := util.DefaultTLSConfig()
	require.NoError(t, err)

	rdb := srv.NewClientWithOption(&redis.Options{TLSConfig: defaultTLSConfig, Addr: srv.TLSAddr()})
	defer func() { require.NoError(t, rdb.Close()) }()

	doWithTLSClient := func(tlsConfig *tls.Config, f func(c *redis.Client)) {
		c := srv.NewClientWithOption(&redis.Options{TLSConfig: tlsConfig, Addr: srv.TLSAddr()})
		defer func() { require.NoError(t, c.Close()) }()
		f(c)
	}

	t.Run("TLS: plain and TLS ports reach the same server", func(t *testing.T) {
		require.NotEqual(t, srv.Port(), srv.TLSPort())

		c := srv.NewClient()
		defer func() { require.NoError(t, c.Close()) }()

		key := fmt.Sprintf("tls-same-server-%d", time.Now().UnixNano())
		require.NoError(t, c.Set(ctx, key, "plain", 0).Err())
		require.Equal(t, "plain", rdb.Get(ctx, key).Val())
	})

	t.Run("TLS: Not accepting non-TLS connections on a TLS port", func(t *testing.T) {
		c := srv.NewClientWithOption(&redis.Options{Addr: srv.TLSAddr()})
		defer func() { require.NoError(t, c.Close()) }()
		require.Error(t, c.Ping(ctx).Err())
	})

	t.Run("TLS: Verify tls-auth-clients behaves as expected", func(t *testing.T) {
		tlsConfig := &tls.Config{InsecureSkipVerify: true}
		doWithTLSClient(tlsConfig, func(c *redis.Client) { require.Error(t, c.Ping(ctx).Err()) })

		require.NoError(t, rdb.ConfigSet(ctx, "tls-auth-clients", "no").Err())
		doWithTLSClient(tlsConfig, func(c *redis.Client) { require.Equal(t, "PONG", c.Ping(ctx).Val()) })

		require.NoError(t, rdb.ConfigSet(ctx, "tls-auth-clients", "optional").Err())
		doWithTLSClient(tlsConfig, func(c *redis.Client) { require.Equal(t, "PONG", c.Ping(ctx).Val()) })

		require.NoError(t, rdb.ConfigSet(ctx, "tls-auth-clients", "yes").Err())
		doWithTLSClient(tlsConfig, func(c *redis.Client) { require.Error(t, c.Ping(ctx).Err()) })
	})

	t.Run("TLS: Verify tls-protocols behaves as expected", func(t *testing.T) {
		require.NoError(t, rdb.ConfigSet(ctx, "tls-protocols", "TLSv1.2").Err())

		tlsConfig, err := util.DefaultTLSConfig()
		require.NoError(t, err)

		tlsConfig.MaxVersion = tls.VersionTLS11
		doWithTLSClient(tlsConfig, func(c *redis.Client) { require.Error(t, c.Ping(ctx).Err()) })

		tlsConfig.MaxVersion = tls.VersionTLS12
		doWithTLSClient(tlsConfig, func(c *redis.Client) { require.Equal(t, "PONG", c.Ping(ctx).Val()) })
	})

	t.Run("TLS: Verify tls-ciphers behaves as expected", func(t *testing.T) {
		require.NoError(t, rdb.ConfigSet(ctx, "tls-protocols", "TLSv1.2").Err())
		require.NoError(t, rdb.ConfigSet(ctx, "tls-ciphers", "DEFAULT:-AES128-SHA256").Err())

		tlsConfig, err := util.DefaultTLSConfig()
		require.NoError(t, err)

		tlsConfig.CipherSuites = []uint16{tls.TLS_RSA_WITH_AES_128_CBC_SHA256}
		doWithTLSClient(tlsConfig, func(c *redis.Client) { require.Error(t, c.Ping(ctx).Err()) })

		tlsConfig.CipherSuites = []uint16{tls.TLS_RSA_WITH_AES_256_GCM_SHA384}
		doWithTLSClient(tlsConfig, func(c *redis.Client) { require.Equal(t, "PONG", c.Ping(ctx).Val()) })

		require.NoError(t, rdb.ConfigSet(ctx, "tls-ciphers", "DEFAULT").Err())
		tlsConfig.CipherSuites = []uint16{tls.TLS_RSA_WITH_AES_128_CBC_SHA256}
		doWithTLSClient(tlsConfig, func(c *redis.Client) { require.Equal(t, "PONG", c.Ping(ctx).Val()) })

		require.NoError(t, rdb.ConfigSet(ctx, "tls-protocols", "").Err())
		require.NoError(t, rdb.ConfigSet(ctx, "tls-ciphers", "DEFAULT").Err())
	})

	doWithTCPTLSClient := func(tlsConfig *tls.Config, f func(c *util.TCPClient)) {
		c := srv.NewTCPTLSClient(tlsConfig)
		defer func() { require.NoError(t, c.Close()) }()
		f(c)
	}

	t.Run("TLS: Verify tls-prefer-server-ciphers behaves as expected", func(t *testing.T) {
		require.NoError(t, rdb.ConfigSet(ctx, "tls-protocols", "TLSv1.2").Err())
		require.NoError(t, rdb.ConfigSet(ctx, "tls-ciphers", "AES128-SHA256:AES256-GCM-SHA384").Err())

		tlsConfig, err := util.DefaultTLSConfig()
		require.NoError(t, err)
		tlsConfig.CipherSuites = []uint16{tls.TLS_RSA_WITH_AES_256_GCM_SHA384, tls.TLS_RSA_WITH_AES_128_CBC_SHA256}

		doWithTCPTLSClient(tlsConfig, func(c *util.TCPClient) {
			require.NoError(t, c.WriteArgs("PING"))
			c.MustRead(t, "+PONG")
			require.Equal(t, c.TLSState().CipherSuite, tls.TLS_RSA_WITH_AES_256_GCM_SHA384)
		})

		require.NoError(t, rdb.ConfigSet(ctx, "tls-prefer-server-ciphers", "yes").Err())
		doWithTCPTLSClient(tlsConfig, func(c *util.TCPClient) {
			require.NoError(t, c.WriteArgs("PING"))
			c.MustRead(t, "+PONG")
			require.Equal(t, c.TLSState().CipherSuite, tls.TLS_RSA_WITH_AES_128_CBC_SHA256)
		})

		require.NoError(t, rdb.ConfigSet(ctx, "tls-protocols", "").Err())
		require.NoError(t, rdb.ConfigSet(ctx, "tls-ciphers", "DEFAULT").Err())
	})
}

// Lowering `workers` removes workers and moves their connections to the remaining ones
// (Worker::MigrateConnection). TLS connections can't be moved between event loops, so they
// stay on their worker and are closed when it's freed, like subscribed or blocked clients.
// A removed worker's event loop runs for up to 10 more seconds and is then freed by the
// server cron, so connections are checked both right after the change and after that.
func TestTLSConnectionMigration(t *testing.T) {
	if !util.TLSEnable() {
		t.Skip("TLS tests run only if tls enabled.")
	}

	ctx := context.Background()

	srv := util.StartTLSServer(t, map[string]string{"workers": "4"})
	defer srv.Close()

	defaultTLSConfig, err := util.DefaultTLSConfig()
	require.NoError(t, err)

	admin := srv.NewClient()
	defer func() { require.NoError(t, admin.Close()) }()

	// Raw connections are used because go-redis silently replaces a pooled connection
	// that the server has closed, which would hide the closes this test looks for.
	type rawConn struct {
		c net.Conn
		r *bufio.Reader
	}
	ping := func(rc *rawConn) (time.Duration, error) {
		start := time.Now()
		require.NoError(t, rc.c.SetDeadline(start.Add(2*time.Second)))
		if _, err := rc.c.Write([]byte("*1\r\n$4\r\nPING\r\n")); err != nil {
			return time.Since(start), err
		}
		line, err := rc.r.ReadString('\n')
		if err == nil && line != "+PONG\r\n" {
			err = fmt.Errorf("unexpected reply %q", line)
		}
		return time.Since(start), err
	}

	// Which worker accepts a connection is up to the kernel, so open enough connections
	// that some are certain to be on the workers being removed.
	const numConns = 16
	openConns := func(dial func() (net.Conn, error)) []*rawConn {
		conns := make([]*rawConn, 0, numConns)
		for i := 0; i < numConns; i++ {
			c, err := dial()
			require.NoError(t, err)
			rc := &rawConn{c: c, r: bufio.NewReader(c)}
			_, err = ping(rc)
			require.NoError(t, err)
			conns = append(conns, rc)
		}
		return conns
	}
	tlsConns := openConns(func() (net.Conn, error) { return tls.Dial("tcp", srv.TLSAddr(), defaultTLSConfig) })
	plainConns := openConns(func() (net.Conn, error) { return net.Dial("tcp", srv.HostPort()) })
	defer func() {
		for _, rc := range append(tlsConns, plainConns...) {
			_ = rc.c.Close()
		}
	}()

	requireAllAnswer := func(t *testing.T, name string, conns []*rawConn) {
		var failed []string
		for i, rc := range conns {
			if _, err := ping(rc); err != nil {
				failed = append(failed, fmt.Sprintf("#%d: %v", i, err))
			}
		}
		require.Empty(t, failed, "%s connections that stopped answering", name)
	}

	require.NoError(t, admin.ConfigSet(ctx, "workers", "1").Err())

	t.Run("TLS: connections answer right after workers are removed", func(t *testing.T) {
		requireAllAnswer(t, "plain", plainConns)
		requireAllAnswer(t, "TLS", tlsConns)
	})

	// Wait out the removed workers' 10s graceful stop and the 5s cron that frees them.
	// Nothing observable marks that point, so a fixed wait is used.
	time.Sleep(20 * time.Second)

	t.Run("TLS: connections on removed workers are closed, not left hanging", func(t *testing.T) {
		requireAllAnswer(t, "plain", plainConns)

		closed := 0
		var hung []string
		for i, rc := range tlsConns {
			elapsed, err := ping(rc)
			if err == nil {
				continue
			}
			var netErr net.Error
			if (errors.As(err, &netErr) && netErr.Timeout()) || elapsed >= time.Second {
				hung = append(hung, fmt.Sprintf("#%d after %v: %v", i, elapsed.Round(time.Millisecond), err))
				continue
			}
			closed++
		}
		require.Empty(t, hung, "TLS connections that neither answered nor were closed")
		require.Positive(t, closed, "no TLS connection was on a removed worker")
		t.Logf("%d of %d TLS connections were closed with their worker", closed, numConns)
	})

	t.Run("TLS: server survives closing the TLS connections", func(t *testing.T) {
		for _, rc := range tlsConns {
			_ = rc.c.Close()
		}
		require.Eventually(t, func() bool {
			return admin.Ping(ctx).Val() == "PONG"
		}, 5*time.Second, 100*time.Millisecond)
		c := srv.NewClientWithOption(&redis.Options{TLSConfig: defaultTLSConfig, Addr: srv.TLSAddr()})
		defer func() { _ = c.Close() }()
		require.Equal(t, "PONG", c.Ping(ctx).Val())
	})
}

func TestTLSReplica(t *testing.T) {
	if !util.TLSEnable() {
		t.Skip("TLS tests run only if tls enabled.")
	}

	ctx := context.Background()

	srv := util.StartTLSServer(t, map[string]string{})
	defer srv.Close()

	defaultTLSConfig, err := util.DefaultTLSConfig()
	require.NoError(t, err)

	sc := srv.NewClientWithOption(&redis.Options{TLSConfig: defaultTLSConfig, Addr: srv.TLSAddr()})
	defer func() { require.NoError(t, sc.Close()) }()

	replica := util.StartTLSServer(t, map[string]string{
		"tls-replication": "yes",
		"slaveof":         fmt.Sprintf("%s %d", srv.Host(), srv.TLSPort()),
	})
	defer replica.Close()

	rc := replica.NewClientWithOption(&redis.Options{TLSConfig: defaultTLSConfig, Addr: replica.TLSAddr()})
	defer func() { require.NoError(t, rc.Close()) }()

	t.Run("TLS: Replication (incremental)", func(t *testing.T) {
		time.Sleep(1000 * time.Millisecond)
		require.Equal(t, rc.Get(ctx, "a").Val(), "")
		require.Equal(t, rc.Get(ctx, "b").Val(), "")
		require.NoError(t, sc.Set(ctx, "a", "1", 0).Err())
		require.NoError(t, sc.Set(ctx, "b", "2", 0).Err())
		util.WaitForOffsetSync(t, sc, rc, 5*time.Second)
		require.Equal(t, rc.Get(ctx, "a").Val(), "1")
		require.Equal(t, rc.Get(ctx, "b").Val(), "2")
	})

	require.NoError(t, sc.Set(ctx, "c", "3", 0).Err())

	replica2 := util.StartTLSServer(t, map[string]string{
		"tls-replication": "yes",
		"slaveof":         fmt.Sprintf("%s %d", srv.Host(), srv.TLSPort()),
	})
	defer replica2.Close()

	rc2 := replica2.NewClientWithOption(&redis.Options{TLSConfig: defaultTLSConfig, Addr: replica2.TLSAddr()})
	defer func() { require.NoError(t, rc2.Close()) }()

	t.Run("TLS: Replication (full)", func(t *testing.T) {
		util.WaitForOffsetSync(t, sc, rc2, 5*time.Second)
		require.Equal(t, rc2.Get(ctx, "a").Val(), "1")
		require.Equal(t, rc2.Get(ctx, "b").Val(), "2")
		require.Equal(t, rc2.Get(ctx, "c").Val(), "3")
	})
}

func TestTLSReplicaSNI(t *testing.T) {
	if !util.TLSEnable() {
		t.Skip("TLS tests run only if tls enabled.")
	}

	tlsConfig, err := util.DefaultTLSConfig()
	require.NoError(t, err)

	serverNames := make(chan string, 1)
	serverTLSConfig := tlsConfig.Clone()
	serverTLSConfig.ServerName = ""
	serverTLSConfig.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		serverNames <- hello.ServerName
		return nil, nil
	}
	listener, err := tls.Listen("tcp", ":0", serverTLSConfig)
	require.NoError(t, err)
	defer listener.Close()
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.(*tls.Conn).Handshake()
	}()

	replica := util.StartTLSServer(t, map[string]string{
		"tls-replication": "yes",
	})
	defer replica.Close()

	replicaClient := replica.NewClientWithOption(&redis.Options{TLSConfig: tlsConfig, Addr: replica.TLSAddr()})
	defer func() { require.NoError(t, replicaClient.Close()) }()
	const replicationHost = "localhost"
	require.NoError(t, replicaClient.Do(context.Background(), "slaveof", replicationHost, listener.Addr().(*net.TCPAddr).Port).Err())

	select {
	case serverName := <-serverNames:
		require.Equal(t, replicationHost, serverName)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for TLS ClientHello")
	}
}
