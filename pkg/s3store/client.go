// Package s3store is a thin S3-compatible client for tracking event archives.
// Requests always use path-style URLs (/<bucket>/<key>).
// Put/Get mint a presigned URL with the AWS S3 SDK, then transfer bytes over HTTP.
package s3store

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const defaultPresignTTL = 15 * time.Minute

// Config wires a bucket-scoped S3 client.
type Config struct {
	Endpoint  string // e.g. http://obj-gateway:8080 or http://rustfs:9000
	Region    string // default us-east-1
	AccessKey string
	SecretKey string
	Bucket    string
}

// Client uploads and downloads objects via the S3 API.
type Client struct {
	s3      *s3.Client
	presign *s3.PresignClient
	http    *http.Client
	bucket  string
}

// New builds a Client. Empty Endpoint/Bucket/credentials yields Configured=false.
func New(cfg Config) (*Client, error) {
	cfg.Endpoint = strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/")
	cfg.Bucket = strings.TrimSpace(cfg.Bucket)
	cfg.AccessKey = strings.TrimSpace(cfg.AccessKey)
	cfg.SecretKey = strings.TrimSpace(cfg.SecretKey)
	cfg.Region = strings.TrimSpace(cfg.Region)
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}

	c := &Client{bucket: cfg.Bucket, http: newTransferClient()}
	if cfg.Endpoint == "" || cfg.Bucket == "" || cfg.AccessKey == "" || cfg.SecretKey == "" {
		return c, nil
	}

	c.s3 = s3.NewFromConfig(aws.Config{
		Region:      cfg.Region,
		Credentials: credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, ""),
	}, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(cfg.Endpoint)
		o.UsePathStyle = true
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
	c.presign = s3.NewPresignClient(c.s3)
	return c, nil
}

func newTransferClient() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.ResponseHeaderTimeout = 2 * time.Minute
	return &http.Client{Transport: transport}
}

func (c *Client) Configured() bool {
	return c != nil && c.s3 != nil && c.bucket != ""
}

func (c *Client) Bucket() string {
	if c == nil {
		return ""
	}
	return c.bucket
}

// Put uploads body to key (content-type optional; defaults to application/json).
func (c *Client) Put(ctx context.Context, key string, body []byte, contentType string) error {
	if !c.Configured() {
		return fmt.Errorf("s3store: not configured")
	}
	key, err := NormalizeKey(key)
	if err != nil {
		return err
	}
	contentType = strings.TrimSpace(contentType)
	if contentType == "" {
		contentType = "application/json"
	}
	signed, err := c.presign.PresignPutObject(ctx, &s3.PutObjectInput{
		Bucket:      aws.String(c.bucket),
		Key:         aws.String(key),
		ContentType: aws.String(contentType),
	}, s3.WithPresignExpires(defaultPresignTTL))
	if err != nil {
		return err
	}
	return httpPut(ctx, c.http, signed, body)
}

// Get downloads the object at key.
func (c *Client) Get(ctx context.Context, key string) ([]byte, error) {
	if !c.Configured() {
		return nil, fmt.Errorf("s3store: not configured")
	}
	key, err := NormalizeKey(key)
	if err != nil {
		return nil, err
	}
	signed, err := c.presign.PresignGetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	}, s3.WithPresignExpires(defaultPresignTTL))
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, signed.URL, nil)
	if err != nil {
		return nil, err
	}
	res, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, err
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return nil, fmt.Errorf("GET failed: %d %s", res.StatusCode, strings.TrimSpace(string(body)))
	}
	return body, nil
}

func httpPut(ctx context.Context, cli *http.Client, signed *v4.PresignedHTTPRequest, body []byte) error {
	var rdr io.Reader = bytes.NewReader(body)
	if len(body) == 0 {
		rdr = http.NoBody
	}
	req, err := http.NewRequestWithContext(ctx, signed.Method, signed.URL, rdr)
	if err != nil {
		return err
	}
	req.ContentLength = int64(len(body))
	for k, vs := range signed.SignedHeader {
		if strings.EqualFold(k, "host") || strings.EqualFold(k, "content-length") {
			continue
		}
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	res, err := cli.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("PUT failed: %d %s", res.StatusCode, strings.TrimSpace(string(b)))
	}
	return nil
}

// NormalizeKey rejects empty / path-traversal keys.
func NormalizeKey(key string) (string, error) {
	key = strings.TrimSpace(key)
	key = strings.ReplaceAll(key, "\\", "/")
	key = strings.TrimLeft(key, "/")
	if key == "" {
		return "", fmt.Errorf("empty object key")
	}
	if strings.Contains(key, "..") {
		return "", fmt.Errorf("invalid object key")
	}
	return key, nil
}
