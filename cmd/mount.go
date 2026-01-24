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
	"bufio"
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/urfave/cli/v2"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/metric"
	"github.com/juicedata/juicefs/pkg/usage"
	"github.com/juicedata/juicefs/pkg/utils"
	"github.com/juicedata/juicefs/pkg/version"
	"github.com/juicedata/juicefs/pkg/vfs"
)

func cmdMount() *cli.Command {
	return &cli.Command{
		Name:      "mount",
		Action:    mount,
		Category:  "SERVICE",
		Usage:     "Mount a volume",
		ArgsUsage: "META-URL MOUNTPOINT",
		Description: `
Mount the target volume at the mount point.

Examples:
# Mount in foreground
$ juicefs mount redis://localhost /mnt/jfs

# Mount in background with password protected Redis
$ juicefs mount redis://:mypassword@localhost /mnt/jfs -d
# A safer alternative
$ META_PASSWORD=mypassword juicefs mount redis://localhost /mnt/jfs -d

# Mount with a sub-directory as root
$ juicefs mount redis://localhost /mnt/jfs --subdir /dir/in/jfs

# Enable "writeback" mode, which improves performance at the risk of losing objects
$ juicefs mount redis://localhost /mnt/jfs -d --writeback

# Enable "read-only" mode
$ juicefs mount redis://localhost /mnt/jfs -d --read-only

# Disable metadata backup
$ juicefs mount redis://localhost /mnt/jfs --backup-meta 0`,
		Flags: expandFlags(mountFlags(), clientFlags(1.0), shareInfoFlags()),
	}
}

func exposeMetrics(c *cli.Context, registerer prometheus.Registerer, registry *prometheus.Registry) string {
	var ip, port string
	// default set
	ip, port, err := net.SplitHostPort(c.String("metrics"))
	if err != nil {
		logger.Fatalf("metrics format error: %v", err)
	}
	go metric.UpdateMetrics(registerer)
	http.Handle("/metrics", promhttp.HandlerFor(
		registry,
		promhttp.HandlerOpts{
			// Opt into OpenMetrics to support exemplars.
			EnableOpenMetrics: true,
		},
	))
	registerer.MustRegister(collectors.NewBuildInfoCollector())

	// If not set metrics addr,the port will be auto set
	if !c.IsSet("metrics") {
		// If only set consul, ip will auto set
		if c.IsSet("consul") {
			ip, err = utils.GetLocalIp(c.String("consul"))
			if err != nil {
				logger.Errorf("Get local ip failed: %v", err)
				return ""
			}
		}
	}

	ln, err := net.Listen("tcp", net.JoinHostPort(ip, port))
	if err != nil {
		// Don't try other ports on metrics set but listen failed
		if c.IsSet("metrics") {
			logger.Errorf("listen on %s:%s failed: %v", ip, port, err)
			return ""
		}
		// Listen port on 0 will auto listen on a free port
		ln, err = net.Listen("tcp", net.JoinHostPort(ip, "0"))
		if err != nil {
			logger.Errorf("Listen failed: %v", err)
			return ""
		}
	}

	go func() {
		if err := http.Serve(ln, nil); err != nil {
			logger.Errorf("Serve for metrics: %s", err)
		}
	}()

	metricsAddr := ln.Addr().String()
	logger.Infof("Prometheus metrics listening on %s", metricsAddr)
	return metricsAddr
}

func wrapRegister(c *cli.Context, mp, name string) (prometheus.Registerer, *prometheus.Registry) {
	commonLabels := prometheus.Labels{"mp": mp, "vol_name": name, "juicefs_version": version.Version()}
	if h, err := os.Hostname(); err == nil {
		commonLabels["instance"] = h
	} else {
		logger.Warnf("cannot get hostname: %s", err)
	}
	if c.IsSet("custom-labels") {
		for _, kv := range strings.Split(c.String("custom-labels"), ";") {
			splited := strings.Split(kv, ":")
			if len(splited) != 2 {
				logger.Fatalf("invalid label format: %s", kv)
			}
			if utils.StringContains([]string{"mp", "vol_name", "instance"}, splited[0]) {
				logger.Warnf("overriding reserved label: %s", splited[0])
			}
			commonLabels[splited[0]] = splited[1]
		}
	}
	registry := prometheus.NewRegistry() // replace default so only JuiceFS metrics are exposed
	registerer := prometheus.WrapRegistererWithPrefix("juicefs_",
		prometheus.WrapRegistererWith(commonLabels, registry))

	registerer.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	registerer.MustRegister(collectors.NewGoCollector())
	return registerer, registry
}

func updateFormat(c *cli.Context) func(*meta.Format) {
	return func(format *meta.Format) {
		if c.IsSet("bucket") {
			format.Bucket = c.String("bucket")
		}
		if c.IsSet("storage") {
			format.Storage = c.String("storage")
		}
		if c.IsSet("storage-class") {
			format.StorageClass = c.String("storage-class")
		}
		if c.IsSet("upload-limit") {
			format.UploadLimit = utils.ParseMbps(c, "upload-limit")
		}
		if c.IsSet("download-limit") {
			format.DownloadLimit = utils.ParseMbps(c, "download-limit")
		}
	}
}

func relPathToAbs(ss []string) []string {
	for i, d := range ss {
		if strings.HasPrefix(d, "/") {
			continue
		} else if strings.HasPrefix(d, "~/") {
			if h, err := os.UserHomeDir(); err == nil {
				ss[i] = filepath.Join(h, d[1:])
			} else {
				logger.Fatalf("Expand user home dir of %s: %s", d, err)
			}
		} else {
			if ad, err := filepath.Abs(d); err == nil {
				ss[i] = ad
			} else {
				logger.Fatalf("Find absolute path of %s: %s", d, err)
			}
		}
	}
	return ss
}

func cacheDirPathToAbs(c *cli.Context) {
	if runtime.GOOS != "windows" {
		if cd := c.String("cache-dir"); cd != "memory" {
			ds := utils.SplitDir(cd)
			ds = relPathToAbs(ds)
			for i, a := range os.Args {
				if a == cd || a == "--cache-dir="+cd {
					os.Args[i] = a[:len(a)-len(cd)] + strings.Join(ds, string(os.PathListSeparator))
				}
			}
		}
	}

	if rpAcLog := c.String("access-log"); rpAcLog != "" {
		ap, err := filepath.Abs(rpAcLog)
		if err == nil && ap != rpAcLog {
			for i, a := range os.Args {
				if a == rpAcLog || a == "--access-log="+rpAcLog {
					os.Args[i] = a[:len(a)-len(rpAcLog)] + ap
					break
				}
			}
		}
	}
}

func daemonRun(c *cli.Context, addr string, vfsConf *vfs.Config) {
	cacheDirPathToAbs(c)
	_ = expandPathForEmbedded(addr)
	// The default log to syslog is only in daemon mode.
	utils.InitLoggers(!c.Bool("no-syslog"))
	err := makeDaemon(c, vfsConf)
	if err != nil {
		logger.Fatalf("Failed to make daemon: %s", err)
	}
	if runtime.GOOS == "linux" {
		log.SetOutput(os.Stderr)
	}
}

func expandPathForEmbedded(addr string) string {
	embeddedSchemes := []string{"sqlite3://", "badger://"}
	for _, es := range embeddedSchemes {
		if strings.HasPrefix(addr, es) {
			path := addr[len(es):]
			absPath, err := filepath.Abs(path)
			if err == nil && absPath != path {
				for i, a := range os.Args {
					if a == addr {
						expanded := es + absPath
						os.Args[i] = expanded
						return expanded
					}
				}
			}
		}
	}
	return addr
}

func getVfsConf(c *cli.Context, metaConf *meta.Config, format *meta.Format, chunkConf *chunk.Config) *vfs.Config {
	cfg := &vfs.Config{
		Meta:   metaConf,
		Format: *format,
		Security: &vfs.SecurityConfig{
			EnableCap:     c.Bool("enable-cap"),
			EnableSELinux: c.Bool("enable-selinux"),
		},
		Version:         version.Version(),
		Chunk:           chunkConf,
		BackupMeta:      utils.Duration(c.String("backup-meta")),
		BackupSkipTrash: c.Bool("backup-skip-trash"),
		Port:            &vfs.Port{DebugAgent: debugAgent, PyroscopeAddr: c.String("pyroscope")},
		PrefixInternal:  c.Bool("prefix-internal"),
		Pid:             os.Getpid(),
		PPid:            os.Getppid(),
		UMask:           0xFFFF,
		HideInternal:    c.Bool("hide-internal"),
	}

	if c.IsSet("umask") {
		umask, err := strconv.ParseUint(c.String("umask"), 8, 16)
		if err != nil {
			logger.Fatalf("invalid umask %s: %s", c.String("umask"), err)
		}
		cfg.UMask = uint16(umask)
	}

	skip_check := os.Getenv("SKIP_BACKUP_META_CHECK") == "true"
	if !skip_check && cfg.BackupMeta > 0 && cfg.BackupMeta < time.Minute*5 {
		logger.Fatalf("backup-meta should not be less than 5 minutes: %s", cfg.BackupMeta)
	}
	return cfg
}

func registerMetaMsg(m meta.Meta, store chunk.ChunkStore, chunkConf *chunk.Config) {
	m.OnMsg(meta.DeleteSlice, func(args ...interface{}) error {
		return store.Remove(args[0].(uint64), int(args[1].(uint32)))
	})
	m.OnMsg(meta.CompactChunk, func(args ...interface{}) error {
		return vfs.Compact(*chunkConf, store, args[0].([]meta.Slice), args[1].(uint64))
	})
}

func readConfig(mp string) ([]byte, error) {
	contents, err := os.ReadFile(filepath.Join(mp, ".jfs.config"))
	if os.IsNotExist(err) {
		contents, err = os.ReadFile(filepath.Join(mp, ".config"))
	}
	return contents, err
}

// 扮演着“配置搬运工”的角色
// 主要任务是从用户输入的命令行参数（cli.Context）中提取信息，并将其转化为元数据层（meta 包）能够理解的 meta.Config 结构体。
func getMetaConf(c *cli.Context, mp string, readOnly bool) *meta.Config {
	// 有默认值的配置对象
	conf := meta.DefaultConf()
	// 对应元数据操作重试次数。
	conf.Retries = c.Int("io-retries")
	// 后台异步删除数据块的最大并发数。
	conf.MaxDeletes = c.Int("max-deletes")
	// 在高并发创建目录时，用于平衡 nlink 准确性与性能的阈值。
	conf.SkipDirNlink = c.Int("skip-dir-nlink")
	conf.ReadOnly = readOnly
	conf.NoBGJob = c.Bool("no-bgjob")
	conf.OpenCache = utils.Duration(c.String("open-cache"))
	conf.OpenCacheLimit = c.Uint64("open-cache-limit")
	conf.Heartbeat = utils.Duration(c.String("heartbeat"))
	conf.MountPoint = mp
	conf.Subdir = c.String("subdir")
	conf.SkipDirMtime = utils.Duration(c.String("skip-dir-mtime"))
	conf.Sid, _ = strconv.ParseUint(os.Getenv("_JFS_META_SID"), 10, 64)
	conf.SortDir = c.Bool("sort-dir")
	conf.FastStatfs = c.Bool("fast-statfs")

	atimeMode := c.String("atime-mode")
	if atimeMode != meta.RelAtime && atimeMode != meta.StrictAtime && atimeMode != meta.NoAtime {
		logger.Warnf("unknown atime-mode \"%s\", changed to %s", atimeMode, meta.NoAtime)
		atimeMode = meta.NoAtime
	}
	conf.AtimeMode = atimeMode

	// Parse network interfaces
	if ifaces := c.String("network-interfaces"); ifaces != "" {
		conf.NetworkInterfaces = strings.Split(ifaces, ",")
		// Trim whitespace from each interface name
		for i := range conf.NetworkInterfaces {
			conf.NetworkInterfaces[i] = strings.TrimSpace(conf.NetworkInterfaces[i])
		}
	}

	return conf
}

// 根据用户命令行参数和文件系统格式化信息，构建数据块（Chunk）管理层的配置对象。
// 如果说 getMetaConf 负责的是文件系统的“大脑”（元数据），那么 getChunkConf 负责的就是文件系统的“肌肉”（数据读写与缓存）
func getChunkConf(c *cli.Context, format *meta.Format) *chunk.Config {
	// 解析用户通过 --cache-mode 指定的本地缓存目录文件权限（八进制，如 0600）
	cm, err := strconv.ParseUint(c.String("cache-mode"), 8, 32)
	if err != nil {
		logger.Warnf("Invalid cache-mode %s, using default value 0600", c.String("cache-mode"))
		// 如果解析失败（输入非法），则回退到默认值 0600（仅当前用户可读写）
		cm = 0600
	}
	chunkConf := &chunk.Config{
		BlockSize:  format.BlockSize * 1024, // 转换为字节 (Format 中单位是 KB)
		Compress:   format.Compression,      // 继承格式化时的压缩算法
		HashPrefix: format.HashPrefix,       // 是否在对象存储 key 前加哈希前缀

		GetTimeout:             utils.Duration(c.String("get-timeout")),                   // 从对象存储读取的超时时间
		PutTimeout:             utils.Duration(c.String("put-timeout")),                   // 写入对象存储的超时时间
		MaxUpload:              c.Int("max-uploads"),                                      // 最大上传并发数
		MaxDownload:            c.Int("max-downloads"),                                    // 最大下载并发数
		MaxStageWrite:          c.Int("max-stage-write"),                                  // 最大分段写入并发数
		MaxRetries:             c.Int("io-retries"),                                       // IO 失败后的重试次数
		Writeback:              c.Bool("writeback"),                                       // 是否开启异步写回模式
		WritebackThresholdSize: int(utils.ParseBytes(c, "writeback-threshold-size", 'B')), // 触发写回的阈值大小
		Prefetch:               c.Int("prefetch"),                                         // 预取并发数
		BufferSize:             utils.ParseBytes(c, "buffer-size", 'M'),                   // 读写缓冲区总大小
		UploadLimit:            utils.ParseMbps(c, "upload-limit") * 1e6 / 8,              // 上传限速 (Mbps 转为 Bytes/s)
		DownloadLimit:          utils.ParseMbps(c, "download-limit") * 1e6 / 8,            // 下载限速
		UploadDelay:            utils.Duration(c.String("upload-delay")),                  // 延迟上传时间
		UploadHours:            c.String("upload-hours"),                                  // 允许上传的时间段

		CacheDir:          c.String("cache-dir"),                           // 本地缓存路径
		CacheSize:         utils.ParseBytes(c, "cache-size", 'M'),          // 缓存总容量
		CacheItems:        c.Int64("cache-items"),                          // 缓存文件对象数量限制
		FreeSpace:         float32(c.Float64("free-space-ratio")),          // 本地磁盘预留剩余空间比例
		CacheMode:         os.FileMode(cm),                                 // 缓存目录权限
		CacheFullBlock:    !c.Bool("cache-partial-only"),                   // 是否缓存整个数据块 (默认是)
		CacheLargeWrite:   c.Bool("cache-large-write"),                     // 大文件写入时是否同时也写入本地缓存
		CacheChecksum:     c.String("verify-cache-checksum"),               // 校验缓存数据的算法
		CacheEviction:     c.String("cache-eviction"),                      // 缓存淘汰策略 (如 LRU)
		CacheScanInterval: utils.Duration(c.String("cache-scan-interval")), // 扫描缓存目录的间隔
		CacheExpire:       utils.Duration(c.String("cache-expire")),        // 缓存失效时间
		OSCache:           os.Getenv("JFS_DROP_OSCACHE") == "",             // 是否利用操作系统的内核页缓存
		AutoCreate:        true,                                            // 自动创建缓存目录
	}
	if c.IsSet("max-readahead") {
		chunkConf.Readahead = int(utils.ParseBytes(c, "max-readahead", 'M'))
	} else {
		// 默认预读 8 个数据块，提升顺序读取性能
		chunkConf.Readahead = 8 * chunkConf.BlockSize
	}

	if chunkConf.UploadLimit == 0 {
		chunkConf.UploadLimit = format.UploadLimit * 1e6 / 8 // 若命令行未设，使用格式化时的限速
	}
	if chunkConf.DownloadLimit == 0 {
		chunkConf.DownloadLimit = format.DownloadLimit * 1e6 / 8 // 配置自检，确保 UUID 匹配及配置项合法
	}
	chunkConf.SelfCheck(format.UUID)
	return chunkConf
}

func initBackgroundTasks(c *cli.Context, vfsConf *vfs.Config, metaConf *meta.Config, m meta.Meta, blob object.ObjectStorage, registerer prometheus.Registerer, registry *prometheus.Registry) {
	metricsAddr := exposeMetrics(c, registerer, registry)
	m.InitMetrics(registerer)
	if !metaConf.NoBGJob {
		m.InitSharedMetrics(registerer)
	}
	vfs.InitMetrics(registerer)
	vfsConf.Port.PrometheusAgent = metricsAddr
	if c.IsSet("consul") {
		metadata := make(map[string]string)
		metadata["mountPoint"] = vfsConf.Meta.MountPoint
		metric.RegisterToConsul(c.String("consul"), metricsAddr, metadata)
		vfsConf.Port.ConsulAddr = c.String("consul")
	}
	if !metaConf.ReadOnly && !metaConf.NoBGJob && vfsConf.BackupMeta > 0 {
		registerer.MustRegister(vfs.LastBackupTimeG)
		registerer.MustRegister(vfs.LastBackupDurationG)
		go vfs.Backup(m, blob, vfsConf.BackupMeta, vfsConf.BackupSkipTrash)
	} else {
		logger.Warnf("Metadata backup is disabled")
	}
	if !c.Bool("no-usage-report") {
		go usage.ReportUsage(m, version.Version())
	}
}

type storageHolder struct {
	object.ObjectStorage
	fmt meta.Format
}

func (h *storageHolder) Shutdown() {
	object.Shutdown(h.ObjectStorage)
}

// 核心作用是实现对象存储配置的热加载。
// 通常情况下，如果你修改了底层存储的 Access Key 或 Token，传统的文件系统可能需要重启挂载点。但通过这个方法，JuiceFS 可以在不中断服务的情况下，自动发现配置变化并切换到新的存储实例。
// format：当前文件系统的基础配置。
// cli：元数据客户端，用于监听配置变化。
// patch：一个回调函数，通常用于将命令行传入的参数（如临时指定的 AK/SK）覆盖到从数据库读取的配置上。
func NewReloadableStorage(format *meta.Format, cli meta.Meta, patch func(*meta.Format)) (object.ObjectStorage, error) {
	// 在创建存储之前，先应用补丁确保配置是最新的。
	if patch != nil {
		patch(format)
	}
	// 根据当前的 format 信息（S3、OSS 等）实例化真正的对象存储连接（ObjectStorage）
	blob, err := createStorage(*format)
	if err != nil {
		return nil, err
	}
	// 封装存储持有者 (Holder)
	holder := &storageHolder{
		ObjectStorage: blob,
		fmt:           *format, // keep a copy to find the change
	}
	// 向元数据服务注册一个回调函数。当其他管理员修改了文件系统配置（如运行 juicefs config）时，元数据服务会通知所有在线客户端，触发这个回调。
	cli.OnReload(func(new *meta.Format) {
		// 对收到的新配置再次应用补丁，保证本地特定的命令行参数不会在重载时丢失。
		if patch != nil {
			patch(new)
		}
		old := &holder.fmt
		// 对比新旧配置中关键的存储字段：存储类型、桶名、AccessKey、SecretKey、SessionToken 和存储类型。
		// 只有当这些核心凭证或路径发生变化时，才触发重新创建逻辑，避免不必要的重连。
		if new.Storage != old.Storage || new.Bucket != old.Bucket || new.AccessKey != old.AccessKey || new.SecretKey != old.SecretKey || new.SessionToken != old.SessionToken || new.StorageClass != old.StorageClass {
			logger.Infof("found new configuration: storage=%s bucket=%s ak=%s storageClass=%s", new.Storage, new.Bucket, new.AccessKey, new.StorageClass)

			newBlob, err := createStorage(*new)
			if err != nil {
				logger.Warnf("object storage: %s", err)
				return
			}
			holder.ObjectStorage = newBlob
			holder.fmt = *new
		}
	})
	return holder, nil
}

func insideContainer() bool {
	if _, err := os.Stat("/.dockerenv"); err == nil {
		return true
	}
	mountinfo, err := os.Open("/proc/1/mountinfo")
	if err != nil {
		if os.IsNotExist(err) {
			return false
		} else {
			logger.Warnf("Open /proc/1/mountinfo: %s", err)
			return false
		}
	}
	defer mountinfo.Close()
	scanner := bufio.NewScanner(mountinfo)
	for scanner.Scan() {
		line := scanner.Text()
		fields := strings.Fields(line)
		if len(fields) > 8 && fields[4] == "/" {
			fstype := fields[8]
			return strings.Contains(fstype, "overlay") || strings.Contains(fstype, "aufs")
		}
	}
	if err = scanner.Err(); err != nil {
		logger.Warnf("scan /proc/1/mountinfo: %s", err)
	}
	return false
}

func getDefaultLogDir() string {
	var defaultLogDir = "/var/log"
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
			homeDir = defaultLogDir
		}
		defaultLogDir = path.Join(homeDir, ".juicefs")
	case "windows":
		homeDir, err := os.UserHomeDir()
		if err != nil {
			logger.Fatalf("%v", err)
		}
		defaultLogDir = path.Join(homeDir, ".juicefs")
	}
	return defaultLogDir
}

// JuiceFS 的 mount 方法是整个文件系统最核心的逻辑，它负责从解析参数、连接存储、处理守护进程（Daemon）切换，直到最终挂载文件系统。
// Stage 0：验证官。检查参数、路径、能否连上 Redis 和 S3，如果不成，直接报错给终端用户。
// Stage 1 (Supervisor)：守护者。作为一个父进程守着服务进程，如果挂载进程崩了，它负责上报或尝试处理。
// Stage 2/3 (Service)：打工人。真正的挂载服务进程，负责把内核的 FUSE 请求翻译成 Redis 和 S3 的操作。
func mount(c *cli.Context) error {
	// 校验参数，至少需要 2 个参数：元数据地址和挂载点
	setup(c, 2)
	// 获取元数据引擎地址（如 redis://...）
	addr := c.Args().Get(0)
	// 在进程列表中隐藏元数据地址中的密码
	removePassword(addr)
	// 获取挂载点路径
	mp := c.Args().Get(1)
	// 获取当前处于第几阶段（0:初始, 1:监控/父进程, 2:挂载服务进程）
	stage := getDaemonStage()
	if stage < 0 || stage > 2 {
		logger.Fatalf("Invalid daemon stage: %d", stage)
	}
	// 检查是否存在父进程监控
	supervisor := os.Getenv("JFS_SUPERVISOR")
	if supervisor != "" || runtime.GOOS == "windows" {
		// Windows 或已有监控时，直接进入服务模式
		stage = 3
	}

	var err error
	// 初始阶段 (Stage 0) 的准备工作
	if stage == 0 || supervisor == "test" {
		// 获取挂载点的绝对路径，限时 3 秒
		err = utils.WithTimeout(context.TODO(), func(context.Context) error {
			mp, err = filepath.Abs(mp)
			return err
		}, time.Second*3)
		if err != nil {
			logger.Fatalf("abs %s: %s", mp, err)
		}
		// 禁止挂载到根目录
		if mp == "/" {
			logger.Fatalf("should not mount on the root directory")
		}
		// 创建挂载点目录（如果不存在）
		prepareMp(mp)
		// 如果用户指定了 --update-fstab，尝试更新 /etc/fstab
		if runtime.GOOS == "linux" && c.Bool("update-fstab") && !calledViaMount(os.Args) && !insideContainer() {
			if os.Getuid() != 0 {
				logger.Warnf("--update-fstab should be used with root")
			} else {
				var e1, e2 error
				// 创建 /sbin/mount.juicefs 软链接
				if e1 = tryToInstallMountExec(); e1 != nil {
					logger.Warnf("failed to create /sbin/mount.juicefs: %s", e1)
				}
				// 将挂载信息写入 fstab
				if e2 = updateFstab(c); e2 != nil {
					logger.Warnf("failed to update fstab: %s", e2)
				}
				if e1 == nil && e2 == nil {
					logger.Infof("Successfully updated fstab, now you can mount with `mount %s`", mp)
				}
			}
		}
	}

	var format = &meta.Format{}
	var metaCli meta.Meta
	var blob object.ObjectStorage
	// 生成元数据配置对象
	metaConf := getMetaConf(c, mp, c.Bool("read-only") || utils.StringContains(strings.Split(c.String("o"), ","), "ro"))
	if runtime.GOOS == "windows" {
		metaConf.CaseInsensi = !c.Bool("case-sensitive")
	}
	// stage 0: check the connection to fail fast
	// stage 2: need the volume name to check if it's already mounted
	// stage 3: the real service process
	if stage != 1 {
		// 创建元数据客户端
		metaCli = meta.NewClient(addr, metaConf)
		// 从元数据引擎加载文件系统格式信息
		format, err = metaCli.Load(true)
		if err != nil {
			return err
		}
	}
	// 获取数据块配置
	chunkConf := getChunkConf(c, format)
	// 获取虚拟文件系统(VFS)配置
	vfsConf := getVfsConf(c, metaConf, format, chunkConf)
	// 设置 FUSE 相关挂载选项
	setFuseOption(c, format, vfsConf)
	if stage == 0 || stage == 3 {
		// 创建对象存储客户端（如 S3, OSS）
		blob, err = NewReloadableStorage(format, metaCli, updateFormat(c))
		if err != nil {
			return fmt.Errorf("object storage: %s", err)
		}
		logger.Infof("Data use %s", blob)

	}

	if stage < 3 {
		// supervisor serves no user request
		// Stage 0 只是校验，先断开连接
		if metaCli != nil {
			if err = metaCli.Shutdown(); err != nil {
				logger.Errorf("[pid=%d] meta shutdown: %s", os.Getpid(), err)
			}
		}
		if blob != nil {
			// test storage at startup to fail fast instead of throwing EIO in the middle of user's workload
			// 如果指定了检查存储，则测试读写
			if c.Bool("check-storage") {
				start := time.Now()
				if err = test(blob); err != nil {
					logger.Errorf("Object storage test failed: %s", err)
					return err
				} else {
					logger.Infof("Object storage test passed in %s", time.Since(start))
				}
			}
			object.Shutdown(blob)
		}
		var foreground bool
		// 决定是否在前台运行
		if runtime.GOOS == "windows" || !c.Bool("background") || os.Getenv("JFS_FOREGROUND") != "" {
			foreground = true
		} else if c.Bool("background") || os.Getenv("__DAEMON_STAGE") != "" {
			foreground = false
		} else {
			foreground = os.Getppid() == 1 && !insideContainer()
		}
		// 前台运行时，开启监控协程检查挂载点是否正常
		if foreground {
			go checkMountpoint(format.Name, mp, c.String("log"), false)
		} else {
			// 核心：Fork 自己，进入后台模式（Stage 1/2）
			daemonRun(c, addr, vfsConf) // only stage 0 needs the vfsConf
		}
		os.Setenv("JFS_SUPERVISOR", strconv.Itoa(os.Getppid()))
		// 最终调用 exec 执行挂载命令
		return launchMount(c, mp, vfsConf)
	} else if runtime.GOOS == "windows" && c.Bool("background") {
		daemonRun(c, addr, vfsConf)
		return nil
	}
	logger.Infof("JuiceFS version %s", version.Version())
	// 服务运行阶段 (Stage 3 / 挂载进程)
	if commPath := os.Getenv("_FUSE_FD_COMM"); commPath != "" {
		vfsConf.CommPath = commPath
		vfsConf.StatePath = fmt.Sprintf("/tmp/state%d.json", os.Getppid())
	}
	// 处理子目录挂载（Chroot）
	if st := metaCli.Chroot(meta.Background(), metaConf.Subdir); st != 0 {
		return st
	}
	// Wrap the default registry, all prometheus.MustRegister() calls should be afterwards
	// 注册 Prometheus 监控指标
	registerer, registry := wrapRegister(c, mp, format.Name)
	// 初始化带本地缓存的块存储
	store := chunk.NewCachedStore(blob, *chunkConf, registerer)
	// 关联元数据与数据存储消息处理
	registerMetaMsg(metaCli, store, chunkConf)
	// 与元数据引擎建立会话（保持心跳）
	err = metaCli.NewSession(true)
	if err != nil {
		logger.Fatalf("new session: %s", err)
	}
	// 当文件系统配置更新时，动态调整限速等参数
	metaCli.OnReload(func(fmt *meta.Format) {
		updateFormat(c)(fmt)
		store.UpdateLimit(fmt.UploadLimit, fmt.DownloadLimit)
	})
	// 创建 VFS 实例（JuiceFS 的业务灵魂）
	v := vfs.NewVFS(vfsConf, metaCli, store, registerer, registry)
	// 注册系统信号处理程序（处理中断、优雅退出）
	installHandler(metaCli, mp, v, blob)
	v.UpdateFormat = updateFormat(c)
	// 启动后台任务（清理旧缓存、刷新元数据等）
	initBackgroundTasks(c, vfsConf, metaConf, metaCli, blob, registerer, registry)
	// 真正阻塞运行的方法，调用 libfuse 进入内核等待读写请求
	mountMain(v, c)
	// 进程退出前，尝试将所有未提交的缓存数据刷入对象存储
	if err := v.FlushAll(""); err != nil {
		logger.Errorf("flush all delayed data: %s", err)
	}
	// 优雅关闭会话
	err = metaCli.CloseSession()
	// 关闭存储连接
	object.Shutdown(blob)
	logger.Infof("The juicefs mount process exit successfully, mountpoint: %s", metaConf.MountPoint)
	return err
}
