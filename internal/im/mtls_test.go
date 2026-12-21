package im

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	pb "harbor-im/api/rpc"
	"harbor-im/pkg/rpcsecurity"
)

func testTLSFiles(t *testing.T) (string, string, string) {
	t.Helper()
	// A per-test CA keeps fixtures independent of local developer certificates.
	dir := t.TempDir()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leaf := &x509.Certificate{SerialNumber: big.NewInt(2), NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, DNSNames: []string{"business", "service-a"}, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, leaf, ca, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	key, err := x509.MarshalECPrivateKey(caKey)
	if err != nil {
		t.Fatal(err)
	}
	for name, block := range map[string]*pem.Block{"ca.crt": {Type: "CERTIFICATE", Bytes: caDER}, "leaf.crt": {Type: "CERTIFICATE", Bytes: der}, "leaf.key": {Type: "EC PRIVATE KEY", Bytes: key}} {
		if err := os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(block), 0600); err != nil {
			t.Fatal(err)
		}
	}
	return filepath.Join(dir, "ca.crt"), filepath.Join(dir, "leaf.crt"), filepath.Join(dir, "leaf.key")
}

func applyTestClientTLS(t *testing.T, c *Config) {
	t.Helper()
	if c.GRPCCA == "" {
		c.GRPCCA, c.GRPCCert, c.GRPCKey = testTLSFiles(t)
	}
	c.GRPCServerName = "business"
}
func applyTestServerTLS(t *testing.T, c *Config) {
	t.Helper()
	applyTestClientTLS(t, c)
}

func TestRPCMutualTLS(t *testing.T) {
	c := Config{}
	applyTestClientTLS(t, &c)
	serverTLS, err := rpcsecurity.NewServerTLS(c.GRPCCA, c.GRPCCert, c.GRPCKey)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(serverTLS)))
	pb.RegisterBusinessServer(server, &rpcBusiness{})
	go server.Serve(listener)
	defer server.Stop()
	for _, scenario := range []string{"valid", "missing", "wrong-server", "wrong-ca", "wrong-client"} {
		missing := scenario != "valid"
		clientTLS, err := rpcsecurity.NewClientTLS(c.GRPCCA, c.GRPCCert, c.GRPCKey, "business")
		if err != nil {
			t.Fatal(err)
		}
		if scenario == "missing" {
			clientTLS.Certificates = nil
		}
		if scenario == "wrong-server" {
			clientTLS.ServerName = "unknown"
		}
		if scenario == "wrong-ca" {
			other := Config{}
			applyTestClientTLS(t, &other)
			otherTLS, e := rpcsecurity.NewClientTLS(other.GRPCCA, other.GRPCCert, other.GRPCKey, "business")
			if e != nil {
				t.Fatal(e)
			}
			clientTLS.Certificates = otherTLS.Certificates
		}
		if scenario == "wrong-client" {
			// A trusted certificate with a different identity must fail the server policy.
			cert := serverTLS.Certificates[0]
			key := cert.PrivateKey.(*ecdsa.PrivateKey)
			caDER, e := os.ReadFile(c.GRPCCA)
			if e != nil {
				t.Fatal(e)
			}
			block, _ := pem.Decode(caDER)
			ca, e := x509.ParseCertificate(block.Bytes)
			if e != nil {
				t.Fatal(e)
			}
			leaf := &x509.Certificate{SerialNumber: big.NewInt(3), NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, DNSNames: []string{"other-service"}, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
			der, e := x509.CreateCertificate(rand.Reader, leaf, ca, &key.PublicKey, key)
			if e != nil {
				t.Fatal(e)
			}
			clientTLS.Certificates[0].Certificate = [][]byte{der}
		}
		conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(credentials.NewTLS(clientTLS)))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err = pb.NewBusinessClient(conn).Execute(ctx, &pb.ExecuteRequest{Operation: "message.send"})
		cancel()
		conn.Close()
		if missing && status.Code(err) != codes.Unavailable {
			t.Fatalf("missing certificate: %v", err)
		}
		if !missing && status.Code(err) != codes.InvalidArgument {
			t.Fatalf("authenticated RPC: %v", err)
		}
	}
}
