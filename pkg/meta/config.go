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

package meta

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/md5"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"github.com/emmansun/gmsm/sm3"
	"github.com/emmansun/gmsm/sm4"
	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/version"
	"github.com/pkg/errors"
)

// Config for clients.
// Config 类的主要作用是定义客户端与元数据服务交互时的运行时行为。
// 与之前提到的 Format（定义文件系统静态存储结构）不同，Config 侧重于动态性能调节和功能控制。它决定了客户端挂载后如何缓存元数据、如何处理后台任务、如何维护连接心跳以及如何处理特定的文件系统语义
type Config struct {
	// 元数据操作失败后的重试次数。
	Retries int
	// 后台任务清理数据块的最大并发数。
	MaxDeletes int
	// 决定是否跳过对目录 nlink（硬链接计数）的准确计算。
	SkipDirNlink int
	// 是否开启文件名大小写不敏感模式。
	// 模拟 Windows/macOS 的行为，例如 File.txt 和 file.txt 会被视为同一个文件。
	CaseInsensi bool
	// 只读挂载开关。
	// 开启后，客户端禁止所有写操作。
	ReadOnly bool
	// 是否禁用后台任务。
	NoBGJob bool // disable background jobs like clean-up, backup, etc.
	// 已打开文件的元数据缓存过期时间
	// 当文件被多次打开时，JuiceFS 会在本地缓存其属性（Attr），避免频繁请求元数据服务器，提升性能。
	OpenCache time.Duration
	// 元数据缓存的最大文件数量（软限制）。
	// 控制内存中缓存多少个文件的元数据，防止在超大规模文件场景下导致客户端 OOM（内存溢出）。
	OpenCacheLimit uint64 // max number of files to cache (soft limit)
	// 客户端与元数据服务心跳同步的间隔，用于检测客户端是否掉线。
	Heartbeat time.Duration
	// 本地挂载点的路径（例如 /jfs）
	MountPoint string
	// 挂载文件系统的某个子目录作为根目录。
	Subdir string
	// 访问时间（atime）的更新策略。
	AtimeMode string
	// 目录统计信息刷入元数据引擎的周期。
	// 如果开启了目录统计，客户端会先在内存中累加，到达此时间间隔后才批量写入数据库，以减轻数据库压力。
	DirStatFlushPeriod time.Duration
	// 在更新文件 mtime 时，跳过更新父目录 mtime 的窗口期。
	SkipDirMtime time.Duration
	// 当前挂载实例的会话 ID。
	Sid uint64
	// 读取目录（readdir）时是否强制进行文件名排序。
	SortDir bool
	// 如果为 true，获取文件系统整体统计信息（如总容量）时将使用估算值或缓存值，而不进行实时精确统计。
	FastStatfs bool
	// 指定用于 IP 发现的网卡列表，在复杂的网络环境下（如多网卡）用于标识客户端来源。
	NetworkInterfaces []string // list of network interfaces to use for IP discovery (empty means all)
}

func DefaultConf() *Config {
	return &Config{Retries: 10, MaxDeletes: 2, Heartbeat: 12 * time.Second, AtimeMode: NoAtime, DirStatFlushPeriod: 1 * time.Second}
}

func (c *Config) SelfCheck() {
	if c.MaxDeletes == 0 {
		logger.Warnf("Deleting object will be disabled since max-deletes is 0")
	}
	if c.Heartbeat != 0 && c.Heartbeat < time.Second {
		logger.Warnf("heartbeat should not be less than 1 second")
		c.Heartbeat = time.Second
	}
	if c.Heartbeat > time.Minute*10 {
		logger.Warnf("heartbeat should not be greater than 10 minutes")
		c.Heartbeat = time.Minute * 10
	}
}

// Format 结构体存储了文件系统被格式化（juicefs format）时的核心配置。
// 配置持久化：它被序列化为 JSON 格式并存储在元数据引擎（如 Redis 或 MySQL）的 setting 表中。
// 一致性校验：每当客户端挂载（mount）文件系统时，会读取此配置，确保客户端的参数与当初格式化时的设定一致（例如，如果格式化时设定了数据加密，客户端就必须具备解密能力）。
// 核心行为定义：它定义了数据如何存储到对象存储中（如 BlockSize）、是否启用高级特性（如 ACL、配额）以及如何回收数据（TrashDays）。
type Format struct {
	// 文件系统的名称。
	Name string
	// 文件系统的唯一标识符，用于区分不同的文件系统实例。
	UUID string
	// 存储类型（例如 s3, oss, gcs, file 等）。
	Storage string
	// 存储类别（例如 AWS S3 的 STANDARD_IA 低频访问）。
	StorageClass string `json:",omitempty"`
	// 对象存储的存储桶地址或名称。
	Bucket string
	// 访问对象存储所需的身份凭证。
	AccessKey    string `json:",omitempty"`
	SecretKey    string `json:",omitempty"`
	SessionToken string `json:",omitempty"`
	// 数据块的大小（默认为 4096 KB，即 4MB）。这是 JuiceFS 切分文件的基本单位，一旦格式化通常不可修改。
	BlockSize int
	// 压缩算法（如 lz4, zstd）。数据存入对象存储前会按此算法压缩。
	Compression string `json:",omitempty"`
	// 数据分片存储的数量，用于在大型存储中分散压力
	Shards int `json:",omitempty"`
	// 是否在对象键（Object Key）前添加哈希前缀，以避免在某些对象存储中出现热点问题。
	HashPrefix bool `json:",omitempty"`
	// 文件系统的硬性总容量限制。
	Capacity uint64 `json:",omitempty"`
	// 文件系统的总 Inode 数量限制。
	Inodes uint64 `json:",omitempty"`
	// 用于加密数据的公钥或对称密钥。
	EncryptKey string `json:",omitempty"`
	// 加密算法名称（如 aes256gcm-rsa）。
	EncryptAlgo string `json:",omitempty"`
	// 标记密钥本身是否被主密码加密。
	KeyEncrypted bool `json:",omitempty"`
	// 限制整个文件系统级别的上传/下载带宽（单位：Mbps）。
	UploadLimit   int64 `json:",omitempty"` // Mbps
	DownloadLimit int64 `json:",omitempty"` // Mbps
	// 回收站保留天数。设置为 0 则彻底禁用回收站，文件删除后立即物理清理。
	TrashDays int
	// 元数据结构的格式版本，用于处理不同版本 JuiceFS 之间的元数据兼容性。
	MetaVersion int `json:",omitempty"`
	// 允许挂载此文件系统的客户端最低和最高版本号。用于强制升级，避免旧版客户端损坏新特性的元数据。
	MinClientVersion string `json:",omitempty"`
	MaxClientVersion string `json:",omitempty"`
	// 是否开启目录统计功能（例如递归统计目录大小）。
	DirStats bool `json:",omitempty"`
	// 是否开启用户和组级别的配额管理。
	UserGroupQuota bool `json:",omitempty"`
	// 是否启用 POSIX ACL（细粒度访问控制列表）。
	EnableACL bool
	// 集成 Apache Ranger 进行统一权限管理所需的 API 地址和服务名。
	RangerRestUrl string `json:",omitempty"`
	RangerService string `json:",omitempty"`

	//kerberos
	// Kerberos 认证的配置文件内容，主要用于 HDFS 等环境。
	KerbConf string `json:",omitempty"`
}

func (f *Format) update(old *Format, force bool) error {
	if force {
		logger.Warnf("Existing volume will be overwrited: %s", old)
	} else {
		var args []interface{}
		switch {
		case f.Name != old.Name:
			args = []interface{}{"name", old.Name, f.Name}
		case f.BlockSize != old.BlockSize:
			args = []interface{}{"block size", old.BlockSize, f.BlockSize}
		case f.Compression != old.Compression:
			args = []interface{}{"compression", old.Compression, f.Compression}
		case f.Shards != old.Shards:
			args = []interface{}{"shards", old.Shards, f.Shards}
		case f.HashPrefix != old.HashPrefix:
			args = []interface{}{"hash prefix", old.HashPrefix, f.HashPrefix}
		case f.MetaVersion != old.MetaVersion:
			args = []interface{}{"meta version", old.MetaVersion, f.MetaVersion}
		}
		if args == nil {
			if f.UUID != old.UUID {
				if err := f.Decrypt(); err != nil {
					return fmt.Errorf("decrypt format: %s", err)
				}
				f.UUID = old.UUID // UUID cannot be changed alone
				if err := f.Encrypt(); err != nil {
					return fmt.Errorf("encrypt format: %s", err)
				}
			}
		} else {
			return fmt.Errorf("cannot update volume %s from %v to %v", args...)
		}
	}
	return nil
}

func (f *Format) RemoveSecret() {
	if f.SecretKey != "" {
		f.SecretKey = "removed"
	}
	if f.SessionToken != "" {
		f.SessionToken = "removed"
	}
	if f.EncryptKey != "" {
		f.EncryptKey = "removed"
	}
}

func (f *Format) String() string {
	t := *f
	t.RemoveSecret()
	s, _ := json.MarshalIndent(t, "", "  ")
	return string(s)
}

func (f *Format) CheckVersion() error {
	if f.MetaVersion > MaxVersion {
		return fmt.Errorf("incompatible metadata version: %d; please upgrade the client", f.MetaVersion)
	}

	ver := version.GetVersion()
	return f.CheckCliVersion(&ver)
}

func (f *Format) CheckCliVersion(ver *version.Semver) error {
	if ver == nil {
		return errors.New("version is nil")
	}

	if f.MinClientVersion != "" {
		minClientVer := version.Parse(f.MinClientVersion)
		r, err := version.CompareVersions(ver, minClientVer)
		if err == nil && r < 0 {
			err = fmt.Errorf("allowed minimum version: %s; please upgrade the client", f.MinClientVersion)
		}
		if err != nil {
			return err
		}
	}
	if f.MaxClientVersion != "" {
		maxClientVer := version.Parse(f.MaxClientVersion)
		r, err := version.CompareVersions(ver, maxClientVer)
		if err == nil && r > 0 {
			err = fmt.Errorf("allowed maximum version: %s; please use an older client", f.MaxClientVersion)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func newCipher(algo string, key string) (cipher.AEAD, error) {
	switch algo {
	case object.SM4GCM:
		block, err := sm4.NewCipher(sm3.Kdf([]byte(key), 16))
		if err != nil {
			return nil, fmt.Errorf("new sm4 cipher: %s", err)
		}
		aead, err := cipher.NewGCM(block)
		if err != nil {
			return nil, fmt.Errorf("new sm4 GCM: %s", err)
		}
		return aead, nil
	default:
		hashKey := md5.Sum([]byte(key))
		block, err := aes.NewCipher(hashKey[:])
		if err != nil {
			return nil, fmt.Errorf("new cipher: %s", err)
		}
		aead, err := cipher.NewGCM(block)
		if err != nil {
			return nil, fmt.Errorf("new GCM: %s", err)
		}
		return aead, nil
	}
}

func (f *Format) Encrypt() error {
	if f.KeyEncrypted || f.SecretKey == "" && f.EncryptKey == "" && f.SessionToken == "" {
		return nil
	}
	ci, err := newCipher(f.EncryptAlgo, f.UUID)
	if err != nil {
		return err
	}
	encrypt := func(k *string) {
		if *k == "" {
			return
		}
		nonce := make([]byte, ci.NonceSize())
		if _, err = io.ReadFull(rand.Reader, nonce); err != nil {
			logger.Fatalf("generate nonce for secret key: %s", err)
		}
		ciphertext := ci.Seal(nil, nonce, []byte(*k), nil)
		buf := make([]byte, ci.NonceSize()+len(ciphertext))
		copy(buf, nonce)
		copy(buf[ci.NonceSize():], ciphertext)
		*k = base64.StdEncoding.EncodeToString(buf)
	}

	encrypt(&f.SecretKey)
	encrypt(&f.SessionToken)
	encrypt(&f.EncryptKey)
	f.KeyEncrypted = true
	return nil
}

func (f *Format) Decrypt() error {
	if !f.KeyEncrypted {
		return nil
	}

	ci, err := newCipher(f.EncryptAlgo, f.UUID)
	if err != nil {
		return err
	}
	decrypt := func(k *string) {
		if *k == "" {
			return
		}
		if *k == "removed" {
			err = fmt.Errorf("secret was removed; please correct it with `config` command")
			return
		}
		buf, e := base64.StdEncoding.DecodeString(*k)
		if e != nil {
			err = fmt.Errorf("decode key: %s", e)
			return
		}
		plaintext, e := ci.Open(nil, buf[:ci.NonceSize()], buf[ci.NonceSize():], nil)
		if e != nil {
			err = fmt.Errorf("open cipher: %s", e)
			return
		}
		*k = string(plaintext)
	}

	decrypt(&f.EncryptKey)
	decrypt(&f.SecretKey)
	decrypt(&f.SessionToken)
	f.KeyEncrypted = false
	return err
}
