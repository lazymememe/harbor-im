package rpcsecurity

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
)

func loadCertificate(
	caFile, certFile, keyFile string,
) (tls.Certificate, *x509.CertPool, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return tls.Certificate{}, nil, err
	}

	caPEM, err := os.ReadFile(caFile)
	if err != nil {
		return tls.Certificate{}, nil, err
	}

	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(caPEM) {
		return tls.Certificate{}, nil, errors.New("failed to parse root certificate")
	}

	return cert, caPool, nil
}

func NewServerTLS(
	caFile, certFile, keyFile string,
) (*tls.Config, error) {
	cert, caPool, err := loadCertificate(caFile, certFile, keyFile)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientCAs:    caPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,

		VerifyConnection: func(state tls.ConnectionState) error {
			if len(state.PeerCertificates) == 0 {
				return errors.New("missing client certificate")
			}

			return state.PeerCertificates[0].VerifyHostname("service-a")
		},
	}, nil
}

func NewClientTLS(
	caFile, certFile, keyFile, serverName string,
) (*tls.Config, error) {
	cert, caPool, err := loadCertificate(caFile, certFile, keyFile)
	if err != nil {
		return nil, err
	}

	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		RootCAs:      caPool,
		ServerName:   serverName,
		MinVersion:   tls.VersionTLS13,
	}, nil
}
