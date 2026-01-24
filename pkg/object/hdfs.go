//go:build !nohdfs
// +build !nohdfs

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

package object

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand"
	"os"
	"os/user"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/colinmarc/hdfs/v2"
	"github.com/colinmarc/hdfs/v2/hadoopconf"
)

var superuser = "hdfs"
var supergroup = "supergroup"

// pkg/object/hdfs.go 实现了 HDFS（Hadoop Distributed File System）作为后端对象存储的适配器。
// 虽然 JuiceFS 通常使用对象存储（如 S3、OSS），但它也支持将 HDFS 作为底层的“数据桶”。这个类将 HDFS 的文件系统接口封装成了 JuiceFS 通用的 ObjectStorage 接口。
// 该类的主要作用是对接 HDFS 集群。它通过调用 Hadoop 的 RPC 协议，允许 JuiceFS 将数据块（Chunks）存储在 HDFS 上。它处理了 HDFS 特有的逻辑，包括：
// 路径映射：将 JuiceFS 的 Key 映射为 HDFS 的绝对路径。
type hdfsclient struct {
	// 继承通用的对象存储基础方法，减少重复代码。
	DefaultObjectStorage
	// HDFS NameNode 的地址，支持多个（HA 模式下以逗号分隔）。
	addr string
	// 在 HDFS 上的根目录路径（例如 /juicefs/data/）。
	basePath string
	// 底层持有的 HDFS 客户端连接对象，执行具体的 RPC 请求。
	c *hdfs.Client
	// HDFS 文件的副本数，默认通常为 3。
	dfsReplication int
	// 创建文件时的掩码，控制 HDFS 上的权限。
	umask os.FileMode
	// 关闭文件时的超时时间。
	closeTimeout time.Duration
	// 关闭文件遇到“副本同步中”错误时的最大重试等待间隔。
	closeMaxDelay time.Duration
}

func (h *hdfsclient) String() string {
	return fmt.Sprintf("hdfs://%s%s", h.addr, h.basePath)
}

func (h *hdfsclient) path(key string) string {
	return h.basePath + key
}

func (h *hdfsclient) Head(ctx context.Context, key string) (Object, error) {
	info, err := h.c.Stat(h.path(key))
	if err != nil {
		return nil, err
	}

	return h.toFile(key, info), nil
}

func (h *hdfsclient) toFile(key string, info os.FileInfo) *file {
	hinfo := info.(*hdfs.FileInfo)
	f := &file{
		obj{
			key,
			info.Size(),
			info.ModTime(),
			info.IsDir(),
			"",
		},
		hinfo.Owner(),
		hinfo.OwnerGroup(),
		info.Mode(),
		false,
	}
	if f.owner == superuser {
		f.owner = "root"
	}
	if f.group == supergroup {
		f.group = "root"
	}
	// stickybit from HDFS is different than golang
	if f.mode&01000 != 0 {
		f.mode &= ^os.FileMode(01000)
		f.mode |= os.ModeSticky
	}
	if info.IsDir() {
		f.size = 0
		if !strings.HasSuffix(f.key, "/") && f.key != "" {
			f.key += "/"
		}
	}
	return f
}

// Get 方法负责从后端存储（此处为 HDFS）读取数据内容。
// 它不仅支持完整读取，还支持高性能的范围读取（Range Read），这是由于 JuiceFS 会将大文件拆分成多个 Chunk 分片存储，读取时经常需要请求某个分片的特定区间。
func (h *hdfsclient) Get(ctx context.Context, key string, off, limit int64, getters ...AttrGetter) (io.ReadCloser, error) {
	// 调用底层 HDFS 客户端的 Open 方法
	// h.path(key) 会将 JuiceFS 的逻辑键（Key）转换为 HDFS 上的绝对路径。如果文件不存在或权限不足，直接返回错误。
	f, err := h.c.Open(h.path(key))
	if err != nil {
		return nil, err
	}

	finfo := f.Stat()
	// 目录过滤：如果请求的对象在 HDFS 上是一个目录，则不返回任何数据。
	// 越界检查：如果偏移量 off 已经超过了文件本身的大小 Size()，说明没有数据可读。
	if finfo.IsDir() || off >= finfo.Size() {
		_ = f.Close()
		return io.NopCloser(bytes.NewBuffer([]byte{})), nil
	}

	if limit > 0 {
		// io.NewSectionReader：这是 Go 标准库提供的工具，
		//它能在不加载整个文件的情况下，从 f 的 off 位置开始，只允许读取 limit 长度的数据。这在处理几百兆的 Chunk 但只需其中几 KB 数据时非常高效。
		return &SectionReaderCloser{
			SectionReader: io.NewSectionReader(f, off, limit),
			Closer:        f,
		}, nil
	}
	return f, nil
}

// Put 方法负责将数据上传到后端存储。对于 HDFS 驱动来说，这个方法不仅要处理数据的传输，还要处理 HDFS 特有的原子性写入、目录自动创建以及副本同步等待等复杂逻辑。
func (h *hdfsclient) Put(ctx context.Context, key string, in io.Reader, getters ...AttrGetter) (err error) {
	// 获取 HDFS 上的绝对路径。
	//如果 key 以目录分隔符（通常是 /）结尾，说明这是一个创建目录的请求，直接调用 HDFS 的 MkdirAll 并根据 umask 设置权限，然后返回。
	p := h.path(key)
	if strings.HasSuffix(p, dirSuffix) {
		return h.c.MkdirAll(p, 0777&^h.umask)
	}
	var tmp string
	if PutInplace {
		tmp = p // 原地写入，直接操作目标文件
	} else {
		// 构造临时文件名，格式如：.文件名.tmp.随机数
		// 为了保证写入的原子性（防止读取到写了一半的文件），默认会先写到一个 .tmp 结尾的临时文件。只有全部写完且成功后，才会通过 Rename 覆盖目标文件。
		name := path.Base(p)
		if len(name) > 200 {
			name = name[:200]
		}
		tmp = path.Join(path.Dir(p), fmt.Sprintf(".%s.tmp.%d", name, rand.Int()))
		// 异常清理：如果写入过程中出错，通过 defer 删除这个临时文件
		defer func() {
			if err != nil {
				_ = h.c.Remove(tmp)
			}
		}()
	}
	// 在 HDFS 上开辟空间。参数指定了副本数（dfsReplication）和 Block 大小（固定 128MB）
	f, err := h.c.CreateFile(tmp, h.dfsReplication, 128<<20, 0666&^h.umask)
	if err != nil {
		// 情况 A：父目录不存在。尝试创建父目录后再重试创建文件
		if pe, ok := err.(*os.PathError); ok && pe.Err == os.ErrNotExist {
			_ = h.c.MkdirAll(path.Dir(p), 0777&^h.umask)
			f, err = h.c.CreateFile(tmp, h.dfsReplication, 128<<20, 0666&^h.umask)
		}
		// 情况 B：临时文件已存在。先删除旧的临时文件再重试
		if pe, ok := err.(*os.PathError); ok && errors.Is(pe.Err, os.ErrExist) {
			_ = h.c.Remove(tmp)
			f, err = h.c.CreateFile(tmp, h.dfsReplication, 128<<20, 0666&^h.umask)
		}
		if err != nil {
			return err
		}
	}
	// 从全局对象池获取一个缓冲区，减少 GC 压力
	buf := bufPool.Get().(*[]byte)
	defer bufPool.Put(buf)
	// 执行实际的数据流拷贝
	// 将输入流 in 中的数据写入到 HDFS 文件句柄 f 中。使用 CopyBuffer 而不是 Copy 是为了复用内存块，提高高并发下的性能。
	_, err = io.CopyBuffer(f, in, *buf)
	if err != nil {
		_ = f.Close()
		return err
	}
	start := time.Now()
	sleeptime := 400 * time.Millisecond
	for {
		err = f.Close()
		// 如果返回 ErrReplicating，说明 HDFS 还在同步副本，且未达到超时时间
		if IsErrReplicating(err) && start.Add(h.closeTimeout).After(time.Now()) {
			time.Sleep(sleeptime)
			sleeptime = min(2*sleeptime, h.closeMaxDelay)
			continue
		} else {
			break
		}
	}
	if err != nil {
		return err
	}
	if !PutInplace {
		// 将临时文件重命名为正式文件名（原子操作）
		err = h.c.Rename(tmp, p)
	}
	return err
}

func min(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

func IsErrReplicating(err error) bool {
	pe, ok := err.(*os.PathError)
	return ok && pe.Err == hdfs.ErrReplicating
}

func (h *hdfsclient) Delete(ctx context.Context, key string, getters ...AttrGetter) error {
	err := h.c.Remove(h.path(key))
	if err != nil && os.IsNotExist(err) {
		err = nil
	}
	return err
}

// List 方法的作用是模拟对象存储的列表接口。
// 由于 HDFS 是传统的层次化文件系统，而 JuiceFS 的对象接口（ObjectStorage）期望一种类似 S3 的扁平化或带分隔符的列表行为，
// 因此这个方法的核心逻辑是在 HDFS 的目录结构上通过“读目录 + 排序 + 过滤”来模拟这种行为。

func (h *hdfsclient) List(ctx context.Context, prefix, marker, token, delimiter string, limit int64, followLink bool) ([]Object, bool, string, error) {
	// JuiceFS 的 HDFS 驱动目前仅支持 / 作为目录分隔符。如果传入其他分隔符，直接返回“不支持”错误。
	if delimiter != "/" {
		return nil, false, "", notSupported
	}
	dir := h.path(prefix)
	var objs []Object
	// 根据 prefix 定位到 HDFS 上的物理目录。如果 prefix 是 dir/file，它会去 dir/ 下查找。
	if !strings.HasSuffix(dir, dirSuffix) {
		// 如果 prefix 不是以 / 结尾，则取其父目录
		dir = path.Dir(dir)
		if !strings.HasSuffix(dir, dirSuffix) {
			dir += dirSuffix
		}
	} else if marker == "" {
		// 如果 prefix 本身就是目录且没有分页标记（marker），先获取该目录自身的元数据
		obj, err := h.Head(ctx, prefix)
		if err != nil {
			if os.IsNotExist(err) {
				return nil, false, "", nil
			}
			return nil, false, "", err
		}
		objs = append(objs, obj)
	}

	file, err := h.c.Open(dir)
	var entries []os.FileInfo
	if file != nil {
		// 读取目录下所有文件和子目录
		entries, err = file.Readdir(0)
	}
	if err != nil {
		if os.IsPermission(err) { // 权限不足时跳过并记日志
			logger.Warnf("skip %s: %s", dir, err)
			return nil, false, "", nil
		}
		if os.IsNotExist(err) {
			return nil, false, "", nil
		}
		return nil, false, "", err
	}

	// make sure they are ordered in full path
	entryMap := make(map[string]fs.FileInfo)
	names := make([]string, len(entries))
	for i, info := range entries {
		if info.IsDir() {
			names[i] = info.Name() + "/" // 目录名加斜杠以符合对象存储惯例
		} else {
			names[i] = info.Name()
		}
		entryMap[names[i]] = info
	}
	// 对象存储的 List 接口要求结果必须按字典序排列。HDFS 的 Readdir 并不保证顺序，因此这里必须手动排序。
	sort.Strings(names) // 按字母顺序排序

	for _, name := range names {
		p := dir + name
		if !strings.HasPrefix(p, h.basePath) {
			continue
		}
		key := p[len(h.basePath):] // 还原回 JuiceFS 的逻辑 key
		// 过滤逻辑：必须匹配 prefix，且必须大于 marker（用于分页续接）
		if !strings.HasPrefix(key, prefix) || (marker != "" && key <= marker) {
			continue
		}
		// 转换为 JuiceFS 的 Object 格式
		f := h.toFile(key, entryMap[name])
		objs = append(objs, f)
		if len(objs) >= int(limit) {
			break
		}
	}
	// 它会判断是否还有更多数据（truncated），并生成下一个 nextMarker 返回给调用者。
	return generateListResult(objs, limit)
}

func (h *hdfsclient) Chtimes(key string, mtime time.Time) error {
	// fixme: need set the atime in hdfs.SetTimesRequestProto to -1 to avoid updating the atime
	// ref: https://hadoop.apache.org/docs/stable/api/org/apache/hadoop/fs/FileSystem.html#setTimes-org.apache.hadoop.fs.Path-long-long-
	return h.c.Chtimes(h.path(key), mtime, mtime)
}

func (h *hdfsclient) Chmod(key string, mode os.FileMode) error {
	return h.c.Chmod(h.path(key), mode)
}

func (h *hdfsclient) Chown(key string, owner, group string) error {
	if owner == "root" {
		owner = superuser
	}
	if group == "root" {
		group = supergroup
	}
	return h.c.Chown(h.path(key), owner, group)
}

func newHDFS(addr, username, sk, token string) (ObjectStorage, error) {
	conf, err := hadoopconf.LoadFromEnvironment()
	if err != nil {
		return nil, fmt.Errorf("Problem loading configuration: %s", err)
	}

	rpcAddr, basePath := parseHDFSAddr(addr, conf)
	options := hdfs.ClientOptionsFromConf(conf)
	if addr != "" {
		options.Addresses = rpcAddr
		logger.Infof("HDFS Addresses: %s, basePath: %s", rpcAddr, basePath)
	}

	if options.KerberosClient != nil {
		options.KerberosClient, err = getKerberosClient()
		if err != nil {
			return nil, fmt.Errorf("Problem with kerberos authentication: %s", err)
		}
	} else {
		if username == "" {
			username = os.Getenv("HADOOP_USER_NAME")
		}
		if username == "" {
			current, err := user.Current()
			if err != nil {
				return nil, fmt.Errorf("get current user: %s", err)
			}
			username = current.Username
		}
		options.User = username
	}

	c, err := hdfs.NewClient(options)
	if err != nil {
		return nil, fmt.Errorf("new HDFS client %s: %s", rpcAddr, err)
	}
	if os.Getenv("HADOOP_SUPER_USER") != "" {
		superuser = os.Getenv("HADOOP_SUPER_USER")
	}
	if os.Getenv("HADOOP_SUPER_GROUP") != "" {
		supergroup = os.Getenv("HADOOP_SUPER_GROUP")
	}

	var replication = 3
	if v, found := conf["dfs.replication"]; found {
		if x, err := strconv.Atoi(v); err == nil {
			replication = x
		}
	}
	var umask uint16 = 022
	if v, found := conf["fs.permissions.umask-mode"]; found {
		if x, err := strconv.ParseUint(v, 8, 16); err == nil {
			umask = uint16(x)
		}
	}
	var closeTimeout = 120 * time.Second
	if v, found := conf["ipc.client.rpc-timeout.ms"]; found {
		if x, err := strconv.Atoi(v); err == nil {
			closeTimeout = time.Duration(x) * time.Millisecond
		}
	}
	var closeMaxDelay = 60 * time.Second
	if v, found := conf["dfs.client.block.write.locateFollowingBlock.max.delay.ms"]; found {
		if x, err := strconv.Atoi(v); err == nil {
			closeMaxDelay = time.Duration(x) * time.Millisecond
		}
	}

	return &hdfsclient{
		addr:           strings.Join(rpcAddr, ","),
		basePath:       basePath,
		c:              c,
		dfsReplication: replication,
		umask:          os.FileMode(umask),
		closeTimeout:   closeTimeout,
		closeMaxDelay:  closeMaxDelay,
	}, nil
}

// addr can be hdfs://nameservice e.g. hdfs://example, hdfs://example/user/juicefs
// convert the nameservice as a comma separated list of host:port by referencing hadoop conf
func parseHDFSAddr(addr string, conf hadoopconf.HadoopConf) (rpcAddresses []string, basePath string) {
	addr = strings.TrimPrefix(addr, "hdfs://")
	sp := strings.SplitN(addr, "/", 2)
	authority := sp[0]

	// check if it is a nameservice
	var nns []string
	confParam := "dfs.namenode.rpc-address." + authority
	for key, value := range conf {
		if key == confParam || strings.HasPrefix(key, confParam+".") {
			nns = append(nns, value)
		}
	}
	if len(nns) > 0 {
		rpcAddresses = nns
	} else {
		rpcAddresses = strings.Split(authority, ",")
	}
	basePath = "/"
	if len(sp) > 1 && len(sp[1]) > 0 {
		basePath += strings.TrimRight(sp[1], "/") + "/"
	}
	return
}

func init() {
	Register("hdfs", newHDFS)
}
