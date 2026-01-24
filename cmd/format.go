/*
 * JuiceFS, Copyright 2020 Juicedata, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package cmd

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	_ "net/http/pprof"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/dustin/go-humanize"
	"github.com/google/uuid"
	"github.com/juicedata/juicefs/pkg/compress"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/utils"
	"github.com/juicedata/juicefs/pkg/version"
	"github.com/pkg/errors"
	"github.com/urfave/cli/v2"
)

func cmdFormat() *cli.Command {
	return &cli.Command{
		Name:      "format",
		Action:    format,
		Category:  "ADMIN",
		Usage:     "Format a volume",
		ArgsUsage: "META-URL NAME",
		Description: `
Create a new JuiceFS volume. Here META-URL is used to set up the metadata engine (Redis, TiKV, MySQL, etc.),
and NAME is the prefix of all objects in data storage.

DEPRECATED: It was also used to change configuration of an existing volume, but now this function is
deprecated, instead please use the "config" command.

Examples:
# Create a simple test volume (data will be stored in a local directory)
$ juicefs format sqlite3://myjfs.db myjfs

# Create a volume with Redis and S3
$ juicefs format redis://localhost myjfs --storage s3 --bucket https://mybucket.s3.us-east-2.amazonaws.com

# Create a volume with password protected MySQL
$ juicefs format mysql://jfs:mypassword@(127.0.0.1:3306)/juicefs myjfs
# A safer alternative
$ META_PASSWORD=mypassword juicefs format mysql://jfs:@(127.0.0.1:3306)/juicefs myjfs

# Create a volume with "quota" enabled
$ juicefs format sqlite3://myjfs.db myjfs --inodes 1000000 --capacity 102400

# Create a volume with "trash" disabled
$ juicefs format sqlite3://myjfs.db myjfs --trash-days 0

Details: https://juicefs.com/docs/community/quick_start_guide`,
		Flags: expandFlags(
			formatStorageFlags(),
			formatFlags(),
			formatManagementFlags(),
			[]cli.Flag{
				&cli.BoolFlag{
					Name:  "force",
					Usage: "overwrite existing format",
				},
				&cli.BoolFlag{
					Name:  "no-update",
					Usage: "don't update existing volume",
				},
			}),
	}
}

func formatStorageFlags() []cli.Flag {
	var defaultBucket = "/var/jfs"
	switch runtime.GOOS {
	case "linux":
		if os.Getuid() == 0 {
			break
		}
		fallthrough
	case "darwin":
		homeDir, err := os.UserHomeDir()
		if err != nil {
			logger.Warn(err)
			homeDir = defaultBucket
		}
		defaultBucket = path.Join(homeDir, ".juicefs", "local")
	case "windows":
		defaultBucket = path.Join("C:/jfs/local")
	}
	return addCategories("DATA STORAGE", []cli.Flag{
		&cli.StringFlag{
			Name:  "storage",
			Value: "file",
			Usage: "object storage type (e.g. s3, gs, oss, cos)",
		},
		&cli.StringFlag{
			Name:  "bucket",
			Value: defaultBucket,
			Usage: "the bucket URL of object storage to store data",
		},
		&cli.StringFlag{
			Name:  "access-key",
			Usage: "access key for object storage (env ACCESS_KEY)",
		},
		&cli.StringFlag{
			Name:  "secret-key",
			Usage: "secret key for object storage (env SECRET_KEY)",
		},
		&cli.StringFlag{
			Name:  "session-token",
			Usage: "session token for object storage",
		},
		&cli.StringFlag{
			Name:  "storage-class",
			Usage: "the default storage class",
		},
	})
}

func formatFlags() []cli.Flag {
	return addCategories("DATA FORMAT", []cli.Flag{
		&cli.StringFlag{
			Name:  "block-size",
			Value: "4M",
			Usage: "size of block in KiB",
		},
		&cli.StringFlag{
			Name:  "compress",
			Value: "none",
			Usage: "compression algorithm (lz4, zstd, none)",
		},
		&cli.StringFlag{
			Name:  "encrypt-rsa-key",
			Usage: "a path to RSA private key (PEM)",
		},
		&cli.StringFlag{
			Name:  "encrypt-algo",
			Usage: "encrypt algorithm (aes256gcm-rsa, chacha20-rsa)",
			Value: object.AES256GCM_RSA,
		},
		&cli.BoolFlag{
			Name:  "hash-prefix",
			Usage: "add a hash prefix to name of objects",
		},
		&cli.IntFlag{
			Name:  "shards",
			Usage: "store the blocks into N buckets by hash of key",
		},
	})
}

func formatManagementFlags() []cli.Flag {
	return addCategories("MANAGEMENT", []cli.Flag{
		&cli.StringFlag{
			Name:  "capacity",
			Usage: "hard quota of the volume limiting its usage of space in GiB",
		},
		&cli.Uint64Flag{
			Name:  "inodes",
			Usage: "hard quota of the volume limiting its number of inodes",
		},
		&cli.IntFlag{
			Name:  "trash-days",
			Value: 1,
			Usage: "number of days after which removed files will be permanently deleted",
		},
		&cli.BoolFlag{
			Name:  "enable-acl",
			Usage: "enable POSIX ACL (this flag is irreversible once enabled)",
		},
		&cli.StringFlag{
			Name:  "ranger-rest-url",
			Usage: "URL of the RangerAdmin",
		},
		&cli.StringFlag{
			Name:  "ranger-service",
			Usage: "Name of the Ranger service used For JuiceFS",
		},
		&cli.StringFlag{
			Name:  "kerberos-config-file",
			Usage: "Path to Kerberos configuration file",
		},
	})
}

func fixObjectSize(s uint64) uint64 {
	const min, max = 64 << 10, 16 << 20
	var bits uint
	for s > 1 {
		bits++
		s >>= 1
	}
	s = s << bits
	if s < min {
		logger.Warnf("block size is too small: %s, use %s instead", humanize.IBytes(s), humanize.IBytes(min))
		s = min
	} else if s > max {
		logger.Warnf("block size is too large: %s, use %s instead", humanize.IBytes(s), humanize.IBytes(max))
		s = max
	}
	return s
}

// createStorage 函数是一个工厂方法，其核心职责是根据文件系统的配置信息，实例化并装饰出一个功能完整的对象存储客户端。
// 它不仅负责建立连接，还处理了 TLS 安全校验、数据分片、存储类型设置以及客户端数据加密等复杂逻辑。
func createStorage(format meta.Format) (object.ObjectStorage, error) {
	// 如果配置文件中的 AccessKey 或 SecretKey 是加密存储的，此处调用解密逻辑将其还原为明文，以便后续建立连接。
	if err := format.Decrypt(); err != nil {
		return nil, fmt.Errorf("format decrypt: %s", err)
	}
	// 设置 HTTP 请求头中的 User-Agent。这有助于在对象存储的访问日志中识别请求来自哪个版本的 JuiceFS。
	object.UserAgent = "JuiceFS-" + version.Version()
	var blob object.ObjectStorage
	var err error
	if u, err := url.Parse(format.Bucket); err == nil {
		// 解析 Bucket 字段（如果是 URL 格式）。如果参数中包含 tls-insecure-skip-verify=true，则配置全局 HTTP 客户端忽略证书错误。
		values := u.Query()
		if values.Get("tls-insecure-skip-verify") != "" {
			var tlsSkipVerify bool
			if tlsSkipVerify, err = strconv.ParseBool(values.Get("tls-insecure-skip-verify")); err != nil {
				return nil, err
			}
			object.GetHttpClient().Transport.(*http.Transport).TLSClientConfig.InsecureSkipVerify = tlsSkipVerify
			values.Del("tls-insecure-skip-verify")
			u.RawQuery = values.Encode()
			format.Bucket = u.String()
		}

		// Configure client TLS when params are provided
		// 如果 URL 中提供了 CA 证书、客户端证书和私钥路径，则配置 HTTP 客户端进行加密的双向认证通信。
		if values.Get("ca-certs") != "" && values.Get("ssl-cert") != "" && values.Get("ssl-key") != "" {

			clientTLSCert, err := tls.LoadX509KeyPair(values.Get("ssl-cert"), values.Get("ssl-key"))
			if err != nil {
				return nil, fmt.Errorf("error loading certificate and key file: %s", err.Error())
			}

			certPool := x509.NewCertPool()
			caCertPEM, err := os.ReadFile(values.Get("ca-certs"))
			if err != nil {
				return nil, fmt.Errorf("error loading CA cert file: %s", err.Error())
			}

			if certAdded := certPool.AppendCertsFromPEM(caCertPEM); !certAdded {
				return nil, fmt.Errorf("error appending CA cert to pool")
			}

			object.GetHttpClient().Transport.(*http.Transport).TLSClientConfig.RootCAs = certPool
			object.GetHttpClient().Transport.(*http.Transport).TLSClientConfig.Certificates = []tls.Certificate{clientTLSCert}
		}
	}

	if format.Shards > 1 {
		// 逻辑：如果分片数大于 1，创建分片存储 (Sharded Storage)
		// 如果启用了 Shards，数据会被分散存储到多个前缀或桶中以提升并发吞吐。
		blob, err = object.NewSharded(strings.ToLower(format.Storage), format.Bucket, format.AccessKey, format.SecretKey, format.SessionToken, format.Shards)
	} else {
		// 逻辑：创建标准的单存储实例
		blob, err = object.CreateStorage(strings.ToLower(format.Storage), format.Bucket, format.AccessKey, format.SecretKey, format.SessionToken)
	}
	if err != nil {
		return nil, err
	}
	// 使用装饰器模式给存储客户端包装一层前缀。所有通过该客户端写入的对象都会自动存放在以 文件系统名/ 为前缀的目录下，实现存储桶内的逻辑隔离。
	blob = object.WithPrefix(blob, format.Name+"/")
	// 如果指定了存储级别（如 S3 的 STANDARD_IA），且底层驱动支持，则设置上传时的默认存储级别，以优化存储成本。
	if format.StorageClass != "" {
		if os, ok := blob.(object.SupportStorageClass); ok {
			err := os.SetStorageClass(format.StorageClass)
			if err != nil {
				logger.Warnf("set storage class %q: %v", format.StorageClass, err)
			}
		} else {
			logger.Warnf("Storage class is not supported by %q, will ignore", format.Storage)
		}
	}
	// 如果开启了客户端加密，系统会包装一层加密滤镜。数据在离开客户端进入网络之前会被加密，确保对象存储侧看到的是完全的密文。
	if format.EncryptKey != "" {
		privKey, err := object.ParsePrivateKeyFromPem([]byte(format.EncryptKey), []byte(os.Getenv("JFS_RSA_PASSPHRASE")))
		if err != nil {
			if errors.Is(err, object.ErrKeyNeedPasswd) {
				return nil, fmt.Errorf("%w: please set the 'JFS_RSA_PASSPHRASE' environment variable", err)
			}
			return nil, fmt.Errorf("parse private key: %s", err)
		}
		encryptor, err := object.NewDataEncryptor(object.NewKeyEncryptor(privKey), format.EncryptAlgo)
		if err != nil {
			return nil, err
		}
		blob = object.NewEncrypted(blob, encryptor)
	}
	return blob, nil
}

var letters = []rune("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")

func randSeq(n int) string {
	b := make([]rune, n)
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	for i := range b {
		b[i] = letters[r.Intn(len(letters))]
	}
	return string(b)
}

// doTesting 函数是存储连通性测试的核心实现。
// 它通过一套“写入-报错处理-读取校验-删除”的逻辑，深度检测当前配置的对象存储是否具备文件系统运行所需的读写权限和数据准确性。

func doTesting(store object.ObjectStorage, key string, data []byte) error {
	ctx := context.Background()
	// 尝试将生成的随机数据写入对象存储。
	if err := store.Put(ctx, key, bytes.NewReader(data)); err != nil {
		// 检测是否是因为“权限不足”（Access Denied）导致的失败。如果是权限问题，通常无法通过代码自动修复，因此直接返回错误。
		if strings.Contains(strings.ToLower(err.Error()), "denied") {
			return fmt.Errorf("Failed to put: %s", err)
		}
		// 如果前面的 Put 失败，很可能是因为 Bucket 还没创建。JuiceFS 会尝试调用 store.Create(ctx) 自动创建 Bucket。
		if err2 := store.Create(ctx); err2 != nil {
			if strings.Contains(err.Error(), "NoSuchBucket") {
				return fmt.Errorf("Failed to create bucket %s: %s, previous error: %s\nPlease create bucket %s manually, then format again.",
					store, err2, err, store)
			} else {
				return fmt.Errorf("Failed to create bucket %s: %s, previous error: %s",
					store, err2, err)
			}
		}
		// 在尝试创建 Bucket 后，进行第二次 Put 写入。如果这次还失败，说明存储确实不可用。
		if err := store.Put(ctx, key, bytes.NewReader(data)); err != nil {
			return fmt.Errorf("Failed to put: %s", err)
		}
	}
	// 从对象存储拉取刚刚写入的对象。
	p, err := store.Get(ctx, key, 0, -1)
	if err != nil {
		return fmt.Errorf("Failed to get: %s", err)
	}
	data2, err := io.ReadAll(p)
	_ = p.Close()
	if err != nil {
		return err
	}
	// 极其关键的一步。
	//通过比对写入的 data 和读取的 data2 是否完全一致，验证对象存储是否发生了数据损坏（Data Corruption）或传输错误。
	if !bytes.Equal(data, data2) {
		return fmt.Errorf("read wrong data: expected %x, got %x", data, data2)
	}
	err = store.Delete(ctx, key)
	if err != nil {
		// it's OK to don't have delete permission, but we should warn user explicitly
		logger.Warnf("Failed to delete, err: %s", err)
	}
	return nil
}

// 主要作用是在正式完成文件系统格式化之前，确保配置的对象存储（Object Storage）是可用的、凭证是正确的，并且拥有读写和删除权限。
func test(store object.ObjectStorage) error {
	// 生成一个随机的对象路径。通过 testing/ 前缀加上 10 位随机字符串（如 testing/A1b2C3d4E5），确保测试操作不会覆盖用户已有的数据
	key := "testing/" + randSeq(10)
	// 初始化一个长度为 100 字节的切片
	data := make([]byte, 100)
	utils.RandRead(data)
	nRetry := 3
	var err error
	for i := 0; i < nRetry; i++ {
		err = doTesting(store, key, data)
		if err == nil {
			break
		}
		logger.Warnf("Test storage %s failed: %s, tries: #%d", store, err, i+1)
		time.Sleep(time.Second * time.Duration(i*3+1))
	}
	if err == nil {
		_ = store.Delete(ctx, "testing/")
	}
	return err
}

func loadEncrypt(keyPath string) string {
	if keyPath == "" {
		return ""
	}
	pem, err := os.ReadFile(keyPath)
	if err != nil {
		logger.Fatalf("load RSA key from %s: %s", keyPath, err)
	}
	return string(pem)
}

func readKerbConf(file string) string {
	if file == "" {
		return ""
	}
	data, err := os.ReadFile(file)
	if err != nil {
		logger.Fatalf("load Kerberos config from %s: %s", file, err)
	}
	return string(data)
}

func format(c *cli.Context) error {
	setup(c, 2)
	removePassword(c.Args().Get(0))
	m := meta.NewClient(c.Args().Get(0), nil)
	name := c.Args().Get(1)
	validName := regexp.MustCompile(`^[a-z0-9][a-z0-9\-]{1,61}[a-z0-9]$`)
	if !validName.MatchString(name) {
		logger.Fatalf("invalid name: %s, only alphabet, number and - are allowed, and the length should be 3 to 63 characters.", name)
	}
	if v := c.String("compress"); compress.NewCompressor(v) == nil {
		logger.Fatalf("Unsupported compress algorithm: %s", v)
	}
	if v := c.Int("trash-days"); v < 0 {
		logger.Fatalf("Invalid trash days: %d", v)
	}
	if v := c.Int("shards"); v > 256 {
		logger.Fatalf("too many shards: %d", v)
	}

	var create, encrypted bool
	format, err := m.Load(false)
	if err == nil {
		if c.Bool("no-update") {
			return nil
		}
		format.Name = name
		for _, flag := range c.LocalFlagNames() {
			switch flag {
			case "capacity":
				format.Capacity = utils.ParseBytes(c, flag, 'G')
			case "inodes":
				format.Inodes = c.Uint64(flag)
			case "bucket":
				format.Bucket = c.String(flag)
			case "access-key":
				format.AccessKey = c.String(flag)
			case "secret-key":
				encrypted = format.KeyEncrypted
				if err := format.Decrypt(); err != nil && strings.Contains(err.Error(), "secret was removed") {
					logger.Warnf("decrypt secrets: %s", err)
				}
				format.SecretKey = c.String(flag)
			case "session-token":
				encrypted = format.KeyEncrypted
				if err := format.Decrypt(); err != nil && strings.Contains(err.Error(), "secret was removed") {
					logger.Warnf("decrypt secrets: %s", err)
				}
				format.SessionToken = c.String(flag)
			case "trash-days":
				format.TrashDays = c.Int(flag)
			case "block-size":
				format.BlockSize = int(fixObjectSize(utils.ParseBytes(c, flag, 'K')) >> 10)
			case "compress":
				format.Compression = c.String(flag)
			case "shards":
				format.Shards = c.Int(flag)
			case "hash-prefix":
				format.HashPrefix = c.Bool(flag)
			case "storage":
				format.Storage = c.String(flag)
			case "encrypt-rsa-key", "encrypt-algo":
				logger.Warnf("Flag %s is ignored since it cannot be updated", flag)
			case "ranger-rest-url":
				format.RangerRestUrl = c.String(flag)
			case "ranger-service":
				format.RangerService = c.String(flag)
			case "kerberos-config-file":
				format.KerbConf = readKerbConf(c.String(flag))
			}
		}
	} else if strings.HasPrefix(err.Error(), "database is not formatted") {
		create = true
		format = &meta.Format{
			Name:             name,
			UUID:             uuid.New().String(),
			Storage:          c.String("storage"),
			StorageClass:     c.String("storage-class"),
			Bucket:           c.String("bucket"),
			AccessKey:        c.String("access-key"),
			SecretKey:        c.String("secret-key"),
			SessionToken:     c.String("session-token"),
			EncryptKey:       loadEncrypt(c.String("encrypt-rsa-key")),
			EncryptAlgo:      c.String("encrypt-algo"),
			Shards:           c.Int("shards"),
			HashPrefix:       c.Bool("hash-prefix"),
			Capacity:         utils.ParseBytes(c, "capacity", 'G'),
			Inodes:           c.Uint64("inodes"),
			BlockSize:        int(fixObjectSize(utils.ParseBytes(c, "block-size", 'K')) >> 10),
			Compression:      c.String("compress"),
			TrashDays:        c.Int("trash-days"),
			DirStats:         true,
			UserGroupQuota:   false,
			MetaVersion:      meta.MaxVersion,
			MinClientVersion: "1.1.0-A",
			EnableACL:        c.Bool("enable-acl"),
			RangerRestUrl:    c.String("ranger-rest-url"),
			RangerService:    c.String("ranger-service"),
			KerbConf:         readKerbConf(c.String("kerberos-config-file")),
		}
		if format.EnableACL {
			format.MinClientVersion = "1.2.0-A"
		}
		if format.RangerRestUrl != "" || format.RangerService != "" {
			format.MinClientVersion = "1.3.0-A"
		}
		if format.KerbConf != "" {
			format.MinClientVersion = "1.4.0-A"
		}

		if format.AccessKey == "" && os.Getenv("ACCESS_KEY") != "" {
			format.AccessKey = os.Getenv("ACCESS_KEY")
			_ = os.Unsetenv("ACCESS_KEY")
		}
		if format.SecretKey == "" && os.Getenv("SECRET_KEY") != "" {
			format.SecretKey = os.Getenv("SECRET_KEY")
			_ = os.Unsetenv("SECRET_KEY")
		}
		if format.SessionToken == "" && os.Getenv("SESSION_TOKEN") != "" {
			format.SessionToken = os.Getenv("SESSION_TOKEN")
			_ = os.Unsetenv("SESSION_TOKEN")
		}
	} else {
		logger.Fatalf("Load metadata: %s", err)
	}
	if format.Storage == "file" || format.Storage == "sqlite3" {
		p, err := filepath.Abs(format.Bucket)
		if err == nil {
			format.Bucket = p
		} else {
			logger.Fatalf("Failed to get absolute path of %s: %s", format.Bucket, err)
		}
		if format.Storage == "file" {
			format.Bucket += "/"
		}
	}

	blob, err := createStorage(*format)
	if err != nil {
		logger.Fatalf("object storage: %s", err)
	}
	logger.Infof("Data use %s", blob)
	if os.Getenv("JFS_NO_CHECK_OBJECT_STORAGE") == "" {
		if err := test(blob); err != nil {
			logger.Fatalf("Storage %s is not configured correctly: %s", blob, err)
		}
		if create {
			if objs, err := object.ListAll(c.Context, blob, "", "", true, false); err == nil {
				for o := range objs {
					if o == nil {
						logger.Warnf("List storage %s failed", blob)
						break
					} else if o.IsDir() || o.Size() == 0 {
						continue
					} else if o.Key() != "testing" && !strings.HasPrefix(o.Key(), "testing/") {
						logger.Fatalf("Storage %s is not empty; please clean it up or pick another volume name", blob)
					}
				}
			} else {
				logger.Warnf("List storage %s failed: %s", blob, err)
			}
			if err = blob.Put(ctx, "juicefs_uuid", strings.NewReader(format.UUID)); err != nil {
				logger.Warnf("Put uuid object: %s", err)
			}
		}
	}

	if create || encrypted {
		if err = format.Encrypt(); err != nil {
			logger.Fatalf("Format encrypt: %s", err)
		}
	}
	if err = m.Init(format, c.Bool("force")); err != nil {
		if create {
			_ = blob.Delete(ctx, "juicefs_uuid")
		}
		logger.Fatalf("format: %s", err)
	}
	logger.Infof("Volume is formatted as %s", format)
	return nil
}
