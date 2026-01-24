//go:build !windows
// +build !windows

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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"os/user"
	"path"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/juicedata/godaemon"
	"github.com/urfave/cli/v2"

	"github.com/juicedata/juicefs/pkg/fuse"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/utils"
	"github.com/juicedata/juicefs/pkg/version"
	"github.com/juicedata/juicefs/pkg/vfs"
)

var mountPid int

func showThreadStack(agentAddr string) {
	if agentAddr == "" {
		return
	}
	client := http.Client{
		Timeout: 10 * time.Second,
	}
	resp, err := client.Get(fmt.Sprintf("http://%s/debug/pprof/goroutine?debug=2", agentAddr))
	if err != nil {
		logger.Warnf("list goroutine from %s: %s", agentAddr, err)
	} else {
		grs, _ := io.ReadAll(resp.Body)
		logger.Infof("list goroutines from %s:\n%s", agentAddr, string(grs))
		_ = resp.Body.Close()
	}
}

// devMinor returns the minor component of a Linux device number.
func devMinor(dev uint64) uint32 {
	minor := dev & 0xff
	minor |= (dev >> 12) & 0xffffff00
	return uint32(minor)
}

func killMountProcess(pid int, dev uint64, lastActive *int64) {
	if pid > 0 {
		logger.Infof("watchdog: kill %d", pid)
		err := syscall.Kill(pid, syscall.SIGABRT)
		if err != nil {
			logger.Warnf("kill %d: %s", pid, err)
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
		// double check
		time.Sleep(time.Second * 10)
		if atomic.LoadInt64(lastActive)+30 > time.Now().Unix() {
			return
		}
	}
	if runtime.GOOS == "linux" && dev > 0 {
		tids, _ := os.ReadDir(fmt.Sprintf("/proc/%d/task", pid))
		for _, tid := range tids {
			stack, err := os.ReadFile(fmt.Sprintf("/proc/%d/task/%s/stack", pid, tid))
			if err == nil && bytes.Contains(stack, []byte("fuse_simple_request")) {
				logger.Errorf("find deadlock in mount process, abort it: %s", string(stack))
				if fuseFd > 0 {
					_ = syscall.Close(fuseFd)
					fuseFd = 0
				}
				f, err := os.OpenFile(fmt.Sprintf("/sys/fs/fuse/connections/%d/abort", devMinor(dev)), os.O_WRONLY, 0777)
				if err != nil {
					logger.Warn(err)
				} else {
					_, _ = f.WriteString("1")
					_ = f.Close()
				}
				break
			}
		}
	}
}

func loadConfig(path string) (string, *vfs.Config, error) {
	for d := path; d != "/"; d = filepath.Dir(d) {
		data, err := readConfig(d)
		if err == nil {
			var conf vfs.Config
			err = json.Unmarshal(data, &conf)
			return d, &conf, err
		}
		if !os.IsNotExist(err) {
			return "", nil, fmt.Errorf("read %s: %w", d, err)
		}
	}
	return "", nil, fmt.Errorf("%s is not inside JuiceFS", path)
}

func watchdog(ctx context.Context, mp string) {
	var lastActive int64
	var pid int
	var agentAddr string
	var dev uint64
	go func() {
		time.Sleep(time.Millisecond * 100) // wait for child process
		atomic.StoreInt64(&lastActive, time.Now().Unix())
		for ctx.Err() == nil {
			var confName = ".config"
			if !vfs.IsSpecialName(confName) {
				confName = ".jfs" + confName
			}
			var confStat syscall.Stat_t
			err := syscall.Stat(filepath.Join(mp, confName), &confStat)
			ino, _ := vfs.GetInternalNodeByName(confName)
			if err == nil && confStat.Ino == uint64(ino) {
				if dev == 0 && runtime.GOOS == "linux" {
					var st syscall.Stat_t
					if err := syscall.Stat(mp, &st); err == nil && st.Ino == 1 {
						dev = uint64(st.Dev)
					}
				}
				if pid == 0 {
					_, conf, err := loadConfig(mp)
					if err == nil {
						logger.Infof("watching %s, pid %d", mp, conf.Pid)
						pid = conf.Pid
						agentAddr = conf.Port.DebugAgent
					} else {
						logger.Warnf("load config: %s", err)
						continue
					}
				}
			}
			atomic.StoreInt64(&lastActive, time.Now().Unix())
			time.Sleep(time.Second * 5)
		}
	}()
	for ctx.Err() == nil {
		now := time.Now().Unix()
		if atomic.LoadInt64(&lastActive)+30 < now {
			showThreadStack(agentAddr)
			time.Sleep(time.Second * 30)
			// double check
			if atomic.LoadInt64(&lastActive)+60 < time.Now().Unix() && ctx.Err() == nil {
				logger.Infof("mount point %s is not active for %s", mp, time.Since(time.Unix(atomic.LoadInt64(&lastActive), 0)))
				showThreadStack(agentAddr)
				killMountProcess(pid, dev, &lastActive)
				atomic.StoreInt64(&lastActive, time.Now().Unix())
				pid = 0
				dev = 0
			}
		}
		time.Sleep(time.Second * 10)
	}
}

// parseFuseFd checks if `mountPoint` is the special form /dev/fd/N (with N >= 0),
// and returns N in this case. Returns -1 otherwise.
func parseFuseFd(mountPoint string) (fd int) {
	dir, file := path.Split(mountPoint)
	if dir != "/dev/fd/" {
		return -1
	}
	fd, err := strconv.Atoi(file)
	if err != nil || fd <= 0 {
		return -1
	}
	return fd
}

func checkMountpoint(name, mp, logPath string, background bool) {
	if parseFuseFd(mp) > 0 {
		logger.Infof("\033[92mOK\033[0m, %s with special mount point %s", name, mp)
		return
	}
	_, oldConf, _ := loadConfig(mp)
	mountTimeOut := 10 // default 10 seconds
	interval := 500    // check every 500 Millisecond
	if tStr, ok := os.LookupEnv("JFS_MOUNT_TIMEOUT"); ok {
		if t, err := strconv.ParseInt(tStr, 10, 64); err == nil {
			mountTimeOut = int(t)
		} else {
			logger.Errorf("invalid env JFS_MOUNT_TIMEOUT: %s %s", tStr, err)
		}
	}
	for i := 0; i < mountTimeOut*1000/interval; i++ {
		time.Sleep(time.Duration(interval) * time.Millisecond)
		st, err := os.Stat(mp)
		if err == nil {
			if sys, ok := st.Sys().(*syscall.Stat_t); ok && sys.Ino == uint64(meta.RootInode) {
				// in pod, pid probably the same
				if csiCommPath == "" && oldConf != nil {
					_, newConf, _ := loadConfig(mp)
					if newConf == nil || newConf.Pid == oldConf.Pid {
						continue
					}
				}
				logger.Infof("\033[92mOK\033[0m, %s is ready at %s", name, mp)
				return
			}
		}
		_, _ = os.Stdout.WriteString(".")
		_ = os.Stdout.Sync()
	}
	_, _ = os.Stdout.WriteString("\n")
	mountDesc := "mount process is not started yet"
	if mountPid != 0 {
		mountDesc = fmt.Sprintf("tried to kill mount process %d", mountPid)
		_ = syscall.Kill(mountPid, syscall.SIGABRT) // Kill and show stack trace
	}
	if background {
		logger.Fatalf("The mount point is not ready in %d seconds (%s), please check the log (%s) or re-mount in foreground", mountTimeOut, mountDesc, logPath)
	} else {
		logger.Fatalf("The mount point is not ready in %d seconds (%s), exit it", mountTimeOut, mountDesc)
	}
}

func checkSvcPort(address string) {
	mountTimeOut := 10
	interval := 500
	for i := 0; i < mountTimeOut*1000/interval; i++ {
		time.Sleep(time.Duration(interval) * time.Millisecond)
		conn, err := net.DialTimeout("tcp", address, 500*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			logger.Infof("\033[92mOK\033[0m, service is ready on %s", address)
			return
		}
		_, _ = os.Stdout.WriteString(".")
		_ = os.Stdout.Sync()
	}
	_, _ = os.Stdout.WriteString("\n")
	logger.Fatalf("The service is not ready in %d seconds, please check the log or restart in foreground", mountTimeOut)
}

func makeDaemonForSvc(c *cli.Context, m meta.Meta, metaUrl, listenAddr string) error {
	cacheDirPathToAbs(c)
	_ = expandPathForEmbedded(metaUrl)

	var attrs godaemon.DaemonAttr
	logfile := c.String("log")
	attrs.OnExit = func(stage int) error {
		if stage == 0 {
			checkSvcPort(listenAddr)
		}
		return nil
	}

	if godaemon.Stage() == 0 {
		var err error
		attrs.Stdout, err = os.OpenFile(logfile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
		if err != nil {
			logger.Errorf("open log file %s: %s", logfile, err)
		} else {
			logger.Infof("open log file %s", logfile)
		}

		conn, err := net.DialTimeout("tcp", listenAddr, 500*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			logger.Fatalf("unable to start the server: %s is already in use", listenAddr)
		}
	}
	if godaemon.Stage() <= 1 {
		err := m.Shutdown()
		if err != nil {
			logger.Errorf("shutdown: %s", err)
		}
	}
	_, _, err := godaemon.MakeDaemon(&attrs)
	return err
}

func getDaemonStage() int {
	return int(godaemon.Stage())
}

func fuseFlags() []cli.Flag {
	return addCategories("FUSE", []cli.Flag{
		&cli.BoolFlag{
			Name:  "enable-xattr",
			Usage: "enable extended attributes (xattr)",
		},
		&cli.BoolFlag{
			Name:  "enable-cap",
			Usage: "enable security.capability xattr",
		},
		&cli.BoolFlag{
			Name:  "enable-selinux",
			Usage: "enable security.selinux xattr",
		},
		&cli.BoolFlag{
			Name:  "enable-ioctl",
			Usage: "enable ioctl (support GETFLAGS/SETFLAGS only)",
		},
		&cli.StringFlag{
			Name:  "root-squash",
			Usage: "mapping local root user (uid = 0) to another one specified as <uid>:<gid>",
		},
		&cli.StringFlag{
			Name:  "all-squash",
			Usage: "mapping all users to another one specified as <uid>:<gid>",
		},
		&cli.BoolFlag{
			Name:  "prefix-internal",
			Usage: "add '.jfs' prefix to all internal files",
		},
		&cli.BoolFlag{
			Name:   "non-default-permission",
			Usage:  "disable `default_permissions` option, only for testing",
			Hidden: true,
		},
		&cli.StringFlag{
			Name:  "max-fuse-io",
			Usage: "maximum size for fuse request",
			Value: "128K",
		},
		&cli.StringFlag{
			Name:  "umask",
			Usage: "umask for new files and directories in octal (overwrite the one from app)",
		},
		&cli.StringFlag{
			Name:  "o",
			Usage: "other FUSE options",
		},
	})
}

func mountFlags() []cli.Flag {
	selfFlags := []cli.Flag{
		&cli.BoolFlag{
			Name:    "f",
			Aliases: []string{"foreground"},
			Hidden:  true,
			Usage:   "run in foreground",
		},
		&cli.BoolFlag{
			Name:    "d",
			Aliases: []string{"background"},
			Usage:   "run in background",
		},
		&cli.BoolFlag{
			Name:  "no-syslog",
			Usage: "disable syslog",
		},
		&cli.StringFlag{
			Name:  "log",
			Value: path.Join(getDefaultLogDir(), "juicefs.log"),
			Usage: "path of log file when running in background",
		},
		&cli.BoolFlag{
			Name:  "force",
			Usage: "force to mount even if the mount point is already mounted by the same filesystem",
		},
		&cli.BoolFlag{
			Name:  "hide-internal",
			Usage: "hide all internal files (.accesslog, .stats, etc.)",
		},
	}
	if runtime.GOOS == "linux" {
		selfFlags = append(selfFlags, &cli.BoolFlag{
			Name:  "update-fstab",
			Usage: "add / update entry in /etc/fstab, will create a symlink from /sbin/mount.juicefs to JuiceFS executable if not existing",
		})
		selfFlags = append(selfFlags, &cli.BoolFlag{
			Name:  "disable-transparent-hugepage",
			Usage: "disable transparent huge page to avoid latency spikes caused by kernel's memory compaction",
		})
	}
	return append(selfFlags, fuseFlags()...)
}

func disableUpdatedb() {
	path := "/etc/updatedb.conf"
	file, err := os.Open(path)
	if err != nil {
		return
	}
	defer file.Close()

	// obtain exclusive and not block flock
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if err == syscall.EAGAIN {
			return
		}
	} else {
		defer func() {
			// release flock
			_ = syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
		}()
	}

	data, err := io.ReadAll(file)
	if err != nil {
		return
	}
	fstype := "fuse.juicefs"
	if bytes.Contains(data, []byte(fstype)) {
		return
	}
	// assume that fuse.sshfs is already in PRUNEFS
	knownFS := "fuse.sshfs"
	p1 := bytes.Index(data, []byte("PRUNEFS"))
	p2 := bytes.Index(data, []byte(knownFS))
	if p1 > 0 && p2 > p1 {
		var nd []byte
		nd = append(nd, data[:p2]...)
		nd = append(nd, fstype...)
		nd = append(nd, ' ')
		nd = append(nd, data[p2:]...)
		err = os.WriteFile(path, nd, 0644)
		if err != nil {
			logger.Warnf("update %s: %s", path, err)
		} else {
			logger.Infof("Add %s into PRUNEFS of %s", fstype, path)
		}
	}
}

func getFuserMountVersion() string {
	var version = "0.0.0"
	out, _ := exec.Command("fusermount", "-V").CombinedOutput()
	ps := strings.Split(string(out), ":")
	if len(ps) > 1 {
		return strings.TrimSpace(ps[1])
	}
	return version
}

func setFuseOption(c *cli.Context, format *meta.Format, vfsConf *vfs.Config) {
	rawOpts, mt, noxattr, noacl, maxWrite := genFuseOptExt(c, format)
	options := vfs.FuseOptions(fuse.GenFuseOpt(vfsConf, rawOpts, mt, noxattr, noacl, maxWrite))
	vfsConf.FuseOpts = &options
}

func genFuseOpt(c *cli.Context, name string) string {
	fuseOpt := c.String("o")
	// todo: remove ?
	prefix := os.Getenv("FSTAB_NAME_PREFIX")
	if prefix == "" {
		prefix = "JuiceFS:"
	}
	fuseOpt += ",fsname=" + prefix + name
	if c.Bool("allow-other") || os.Getuid() == 0 && !strings.Contains(fuseOpt, "allow_other") {
		fuseOpt += ",allow_other"
	}
	switch runtime.GOOS {
	case "darwin":
		fuseOpt += ",allow_recursion"
	case "linux":
		// nonempty has been removed since 3.0.0
		if getFuserMountVersion() < "3.0.0" {
			fuseOpt += ",nonempty"
		}
	}
	fuseOpt = strings.TrimLeft(fuseOpt, ",")
	return fuseOpt
}

// 主要作用是：确保指定的挂载点（Mount Point）目录状态正常，并且当前进程拥有足够的权限。
func prepareMp(mp string) {
	// 如果定义了 CSI（容器存储接口）的通信路径，说明是在 Kubernetes 容器环境下运行，挂载点通常由容器运行时处理，直接跳过此准备逻辑。
	if csiCommPath != "" {
		return
	}
	var fi os.FileInfo
	var ino uint64
	// 尝试获取挂载点目录的信息（Stat）
	// 设置 3 秒超时是为了处理“僵死挂载点”。如果底层文件系统挂了，Stat 会无限期阻塞。通过超时可以检测出这种破损状态。
	err := utils.WithTimeout(context.TODO(), func(context.Context) error {
		var err error
		fi, err = os.Stat(mp)
		return err
	}, time.Second*3)
	// 如果挂载点不存在且路径不含冒号（即本地路径）
	if !strings.Contains(mp, ":") && err != nil {
		// 尝试递归创建该目录。
		err2 := utils.WithTimeout(context.TODO(), func(context.Context) error {
			return os.MkdirAll(mp, 0777)
		}, time.Second*3)
		// 如果提示“文件已存在”但之前的 Stat 却报错，或者操作超时，说明该目录是一个破损的挂载点（例如之前挂载未成功清理导致“Transport endpoint is not connected”）
		if err2 != nil {
			if os.IsExist(err2) || strings.Contains(err2.Error(), "timeout after 3s") {
				// a broken mount point, umount it
				logger.Infof("mountpoint %s is broken: %s, umount it", mp, err)
				_ = doUmount(mp, true)
			} else {
				logger.Fatalf("create %s: %s", mp, err2)
			}
		}
	} else if err == nil {
		// 如果 Stat 成功了，但发现 Inode ID 极小且大小为 0（异常情况），判断其为破损残留，同样执行强制卸载。
		ino, _ = utils.GetFileInode(mp)
		if ino <= uint64(meta.RootInode) && fi.Size() == 0 {
			// a broken mount point, umount it
			logger.Infof("mountpoint %s is broken (ino=%d, size=%d), umount it", mp, ino, fi.Size())
			_ = doUmount(mp, true)
		}
	}
	// 如果是 root 用户，默认拥有最高权限，后续的读写/归属权校验不再需要。
	if os.Getuid() == 0 {
		return
	}
	if ino == uint64(meta.RootInode) {
		return
	}
	switch runtime.GOOS {
	// 检查挂载点目录的 Owner。如果目录不属于当前用户，直接退出并报错。
	case "darwin":
		if fi, err := os.Stat(mp); err == nil {
			if st, ok := fi.Sys().(*syscall.Stat_t); ok {
				if st.Uid != uint32(os.Getuid()) {
					logger.Fatalf("current user should own %s", mp)
				}
			}
		}
	// 通过创建一个名为 .test 的临时文件来测试是否有写权限。如果没有权限（EPERM/EROFS），则报错。这是为了防止挂载后因权限不足无法正常写入数据。
	case "linux":
		f, err := os.CreateTemp(mp, ".test")
		if err != nil && (os.IsPermission(err) || errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EROFS)) {
			logger.Fatalf("Do not have write permission on %s", mp)
		} else if f != nil {
			_ = f.Close()
			_ = os.Remove(f.Name())
		}
	}
}

func genFuseOptExt(c *cli.Context, format *meta.Format) (fuseOpt string, mt int, noxattr, noacl bool, maxWrite int) {
	enableXattr := c.Bool("enable-xattr")
	if format.EnableACL {
		enableXattr = true
	}
	return genFuseOpt(c, format.Name), 1, !enableXattr, !format.EnableACL, int(utils.ParseBytes(c, "max-fuse-io", 'B'))
}

func shutdownGraceful(mp string) {
	_, conf, err := loadConfig(mp)
	if err != nil {
		logger.Warnf("load config from %s: %s", mp, err)
		return
	}
	fuseFd, fuseSetting = getFuseFd(conf.CommPath)
	for i := 0; i < 100 && fuseFd == 0; i++ {
		time.Sleep(time.Millisecond * 100)
		fuseFd, fuseSetting = getFuseFd(conf.CommPath)
	}
	if fuseFd == 0 {
		logger.Warnf("fail to recv FUSE fd from %s", conf.CommPath)
		return
	}
	for i := 0; i < 600; i++ {
		if err := syscall.Kill(conf.Pid, syscall.SIGHUP); err != nil {
			os.Setenv("_FUSE_STATE_PATH", conf.StatePath)
			os.Setenv("_JFS_META_SID", strconv.Itoa(int(conf.Meta.Sid)))
			return
		}
		time.Sleep(time.Millisecond * 100)
	}
	logger.Infof("mount point %s is busy, stop upgrade, mount on top of it", mp)
	err = sendFuseFd(conf.CommPath, fuseSetting, fuseFd)
	if err != nil {
		logger.Warnf("send FUSE fd: %s", err)
	}
	_ = syscall.Close(fuseFd)
	fuseFd = 0
	fuseSetting = []byte("FUSE")
}

func canShutdownGracefully(mp string, newConf *vfs.Config) bool {
	if csiCommPath != "" {
		return false
	}
	var ino uint64
	var err error
	err = utils.WithTimeout(context.TODO(), func(context.Context) error {
		ino, err = utils.GetFileInode(mp)
		return err
	}, time.Second*3)
	if err != nil {
		logger.Warnf("get inode of %s: %s", mp, err)
		_ = doUmount(mp, true)
		return false
	} else if ino != 1 {
		return false
	}
	_, oldConf, err := loadConfig(mp)
	if err != nil {
		if !os.IsNotExist(err) {
			logger.Warnf("load config: %s", err)
		}
		return false
	}
	if oldConf.Pid == 0 || oldConf.CommPath == "" {
		logger.Infof("mount point %s is not ready for upgrade, mount on top of it", mp)
		return false
	}
	if oldConf.Format.Name != newConf.Format.Name {
		logger.Infof("different volume %s != %s, mount on top of it", oldConf.Format.Name, newConf.Format.Name)
		return false
	}
	oldVersion := version.Parse(oldConf.Version)
	if ret, _ := version.CompareVersions(oldVersion, version.Parse("1.2.0")); ret <= 0 {
		oldConf.FuseOpts.MaxWrite = 128 * 1024
	}
	if oldConf.FuseOpts != nil && !reflect.DeepEqual(oldConf.FuseOpts.StripOptions(), newConf.FuseOpts.StripOptions()) {
		logger.Infof("different options, mount on top of it: %v != %v", oldConf.FuseOpts.StripOptions(), newConf.FuseOpts.StripOptions())
		return false
	}
	if oldConf.FuseOpts.DisableXAttrs && !newConf.FuseOpts.DisableXAttrs {
		logger.Infof("Xattr is enabled, mount on top of it")
		return false
	}
	return true
}

func absPath(d string) string {
	if strings.HasPrefix(d, "/") {
		return d
	}
	if strings.HasPrefix(d, "~/") {
		if h, err := os.UserHomeDir(); err == nil {
			return filepath.Join(h, d[1:])
		} else {
			logger.Fatalf("Expand user home dir of %s: %s", d, err)
		}
	}
	d, err := filepath.Abs(d)
	if err != nil {
		logger.Fatalf("Expand %s: %s", d, err)
	}
	return d
}

func buildBoolFlagsMap(c *cli.Context) map[string]bool {
	boolFlags := make(map[string]bool)
	addBoolFlags := func(flags []cli.Flag) {
		for _, flag := range flags {
			if _, ok := flag.(*cli.BoolFlag); ok {
				for _, name := range flag.Names() {
					boolFlags[name] = true
				}
			}
		}
	}
	if c.App != nil {
		addBoolFlags(c.App.Flags)
	}
	if c.Command != nil {
		addBoolFlags(c.Command.Flags)
	}
	return boolFlags
}

func tellFstabOptions(c *cli.Context) string {
	opts := []string{"_netdev,nofail"}
	boolFlags := buildBoolFlagsMap(c)
	for _, s := range os.Args[2:] {
		if !strings.HasPrefix(s, "-") {
			continue
		}
		s = strings.TrimLeft(s, "-")
		s = strings.Split(s, "=")[0]
		if !c.IsSet(s) || s == "update-fstab" || s == "background" || s == "d" {
			continue
		}
		if s == "o" {
			opts = append(opts, c.String(s))
		} else if boolFlags[s] && c.Bool(s) {
			opts = append(opts, s)
		} else if s == "cache-dir" {
			var dirString string
			if c.String(s) == "memory" {
				dirString = "memory"
			} else {
				dirs := utils.SplitDir(c.String(s))
				dirString = strings.Join(relPathToAbs(dirs), string(os.PathListSeparator))
			}
			opts = append(opts, fmt.Sprintf("%s=%s", s, dirString))
		} else {
			opts = append(opts, fmt.Sprintf("%s=%s", s, c.Generic(s)))
		}
	}
	sort.Strings(opts)
	return strings.Join(opts, ",")
}

func updateFstab(c *cli.Context) error {
	addr := expandPathForEmbedded(c.Args().Get(0))
	mp := absPath(c.Args().Get(1))
	var fstab = "/etc/fstab"

	f, err := os.Open(fstab)
	if err != nil {
		return err
	}
	defer f.Close()
	entryIndex := -1
	var lines []string
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		fields := strings.Fields(line)
		if len(fields) >= 6 && fields[2] == "juicefs" && fields[0] == addr && fields[1] == mp {
			entryIndex = len(lines)
		}
		lines = append(lines, line)
	}
	if err = scanner.Err(); err != nil {
		return err
	}
	opts := tellFstabOptions(c)
	entry := fmt.Sprintf("%s  %s  juicefs  %s  0 0", addr, mp, opts)
	if entryIndex >= 0 {
		if entry == lines[entryIndex] {
			return nil
		}
		lines[entryIndex] = entry
	} else {
		lines = append(lines, entry)
	}
	tempFstab := fstab + ".tmp"
	tmpf, err := os.OpenFile(tempFstab, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	defer tmpf.Close()
	if _, err := tmpf.WriteString(strings.Join(lines, "\n") + "\n"); err != nil {
		_ = os.Remove(tempFstab)
		return err
	}
	return os.Rename(tempFstab, fstab)
}

func tryToInstallMountExec() error {
	if _, err := os.Stat("/sbin/mount.juicefs"); err == nil {
		return nil
	}
	src, err := os.Executable()
	if err != nil {
		return err
	}
	return os.Symlink(src, "/sbin/mount.juicefs")
}

func fixCacheDirs(c *cli.Context) {
	cd := c.String("cache-dir")
	if cd == "memory" || strings.HasPrefix(cd, "/") {
		return
	}
	ds := utils.SplitDir(cd)
	for i, d := range ds {
		ds[i] = absPath(d)
	}
	for i, a := range os.Args {
		if i > 0 && os.Args[i-1] == "--cache-dir" && a == cd || a == "--cache-dir="+cd {
			os.Args[i] = a[:len(a)-len(cd)] + strings.Join(ds, string(os.PathListSeparator))
		}
	}
}

func makeDaemon(c *cli.Context, conf *vfs.Config) error {
	var attrs godaemon.DaemonAttr
	logfile := c.String("log")
	mp := conf.Meta.MountPoint
	attrs.OnExit = func(stage int) error {
		if stage == 0 {
			checkMountpoint(conf.Format.Name, mp, logfile, true)
		}
		return nil
	}

	// the current dir will be changed to root in daemon,
	// so the mount point has to be an absolute path.
	if godaemon.Stage() == 0 {
		mp := c.Args().Get(1)
		amp, err := filepath.Abs(mp)
		if err == nil && amp != mp {
			for i := len(os.Args) - 1; i > 2; i-- {
				if os.Args[i] == mp {
					// FIXME: it could be other options
					os.Args[i] = amp
					break
				}
			}
		}
		fixCacheDirs(c)

		_ = os.MkdirAll(filepath.Dir(logfile), 0755)
		attrs.Stdout, err = os.OpenFile(logfile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
		if err != nil {
			logger.Errorf("open log file %s: %s", logfile, err)
		}
	}
	_, _, err := godaemon.MakeDaemon(&attrs)
	return err
}

func increaseRlimit() {
	var n uint64 = 100000
	err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &syscall.Rlimit{Max: n, Cur: n})
	for err != nil && n > 1024 {
		n = n * 2 / 3
		err = syscall.Setrlimit(syscall.RLIMIT_NOFILE, &syscall.Rlimit{Max: n, Cur: n})
	}
	if err != nil {
		logger.Warnf("setrlimit to %d: %s", n, err)
	}
}

// installHandler 函数扮演着“信号指挥官”的角色。它的主要职责是监听操作系统的信号（如 Ctrl+C、终端关闭或平滑重启信号），并确保在退出前将内存中的缓存数据安全地刷入存储，防止数据丢失。
func installHandler(m meta.Meta, mp string, v *vfs.VFS, blob object.ObjectStorage) {
	// Go will catch all the signals
	// 忽略管道破裂信号，防止进程因 Socket 读写中断意外退出
	signal.Ignore(syscall.SIGPIPE)
	// 创建一个缓冲区为 10 的信号通道
	signalChan := make(chan os.Signal, 10)
	// 注册监听三种信号：
	// SIGTERM (默认终止), SIGINT (Ctrl+C), SIGHUP (终端挂起/平滑重启标志)
	signal.Notify(signalChan, syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)
	go func() {
		for {
			// 阻塞等待信号
			sig := <-signalChan
			logger.Infof("Received signal %s, exiting...", sig.String())
			// SIGHUP 是 JuiceFS 热接管/热重启的关键触发点：
			if sig == syscall.SIGHUP {
				// 定义状态保存文件路径
				path := fmt.Sprintf("/tmp/state%d.json", os.Getppid())
				// 第一次 Flush：尝试将内存中所有待写数据持久化
				if err := v.FlushAll(""); err == nil {
					// 关闭 FUSE 会话，停止接收新的请求
					fuse.Shutdown()
					// 第二次 Flush：将当前所有打开的文件句柄状态保存到 state 文件
					err = v.FlushAll(path)
					if err != nil {
						logger.Fatalf("flush buffered data failed: %s", err)
					}
					// 同步元数据会话状态到数据库
					m.FlushSession()
					object.Shutdown(blob)
					logger.Warnf("exit with code 1")
					os.Exit(1)
				} else {
					logger.Warnf("flush buffered data failed: %s, don't restart", err)
					continue
				}
			}
			// 为了防止程序在退出时因为某些 IO 阻塞导致死锁（从而一直占着挂载点），JuiceFS 设置了一个 30 秒的“自杀开关”：
			go func() {
				time.Sleep(time.Second * 30)
				if err := v.FlushAll(""); err != nil {
					logger.Errorf("flush all: %s", err)
				}
				// 如果 30 秒还没正常卸载完毕，记录错误并强制自杀退出
				logger.Errorf("exit after receiving signal %s, but umount does not finish in 30 seconds, force exit", sig)
				os.Exit(meta.UmountCode)
			}()
			// 在后台启动卸载（umount）逻辑。一旦卸载成功，内核会通知 FUSE 进程，从而引发程序的正常链式退出。
			go func() { _ = doUmount(mp, true) }()
		}
	}()
}

// 核心职责是：以“父子进程”模式启动并监控挂载进程。
// 简单来说，当你运行 juicefs mount 时，当前进程会变成一个“监控器”（父进程），它通过 launchMount 创建一个子进程来执行真正的挂载逻辑。如果子进程崩溃，父进程负责尝试重启它，并处理信号传递。
func launchMount(c *cli.Context, mp string, conf *vfs.Config) error {
	// 提高进程可打开的文件句柄上限（ulimit -n）
	increaseRlimit()
	// 将 OOM Killer 分数设为最低，防止系统因内存不足优先杀掉挂载进程
	utils.AdjustOOMKiller(-1000)
	// 设置 IO 刷新策略，确保数据持久化
	utils.SetIOFlusher()

	if c.Bool("disable-transparent-hugepage") {
		// 如果用户指定，禁用透明大页（THP），减少某些场景下的内存管理延迟
		utils.DisableTHP()
	}
	// 如果发现已存在旧挂载点且支持平滑重启，则执行平滑关闭
	if canShutdownGracefully(mp, conf) {
		shutdownGraceful(mp)
	}
	// 设置环境变量，告知子进程通信地址
	os.Setenv("_FUSE_FD_COMM", serverAddress)
	// 启动一个 Unix Domain Socket 服务，用于在进程间传递 FUSE 的文件描述符（fd）
	serveFuseFD(serverAddress)
	// 退出时删除 Socket 文件
	defer os.Remove(serverAddress)
	// 获取当前 juicefs 二进制文件的路径，用于后续通过 exec 重新拉起子进程
	path, err := os.Executable()
	if err != nil {
		return fmt.Errorf("find executable: %s", err)
	}
	start := time.Now()
	for attempt := 0; ; attempt++ {
		// 如果 10 秒内连续失败 3 次，则认为环境有致命错误，彻底放弃
		if attempt == 3 && time.Since(start) < time.Second*10 {
			return fmt.Errorf("fail 3 times in %s, give up", time.Since(start))
		}
		// For volcengine VKE serverless container, no umount before mount when
		// `JFS_NO_UMOUNT` environment provided
		noUmount := os.Getenv("JFS_NO_UMOUNT")
		// 如果不是第一次尝试且未禁止卸载，先尝试强制卸载旧挂载点，防止目录被占用
		if fuseFd == 0 && (attempt > 0 || noUmount == "0") {
			_ = doUmount(mp, true)
		}
		if runtime.GOOS == "linux" {
			if !utils.Exists(serverAddress) {
				serveFuseFD(serverAddress)
			}
		}

		mountPid = 0
		// 使用完全相同的参数再次运行 juicefs
		cmd := exec.Command(path, os.Args[1:]...)
		cmd.Stdin = os.Stdin
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		err = cmd.Start()
		if err != nil {
			logger.Errorf("start process %s: %s", path, err)
			time.Sleep(time.Second)
			continue
		}
		os.Unsetenv("_FUSE_STATE_PATH")
		mountPid = cmd.Process.Pid
		// 如果有人给父进程发信号（如 Ctrl+C），父进程要把这个信号“转发”给子进程。
		notInCSI := os.Getenv("JFS_SUPER_COMM") == ""
		signalChan := make(chan os.Signal, 10)
		if notInCSI {
			signal.Notify(signalChan, syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)
			go func() {
				for {
					sig := <-signalChan
					if sig == nil {
						return
					}
					logger.Infof("received signal %s, propagating to child process %d...", sig.String(), mountPid)
					if err := cmd.Process.Signal(sig); err != nil && !errors.Is(err, os.ErrProcessDone) {
						logger.Errorf("send signal %s to %d: %s", sig.String(), mountPid, err)
					}
				}
			}()
		}

		ctx, cancel := context.WithCancel(context.TODO())
		// 启动看门狗协程，监控挂载点状态
		go watchdog(ctx, mp)
		// 父进程在此阻塞，等待子进程退出
		err = cmd.Wait()
		// 子进程退出后，停止看门狗
		cancel()
		if notInCSI {
			signal.Stop(signalChan)
		}
		close(signalChan)
		if err == nil {
			return nil
		} else {
			var exitError *exec.ExitError
			// 检查是否是由于用户手动 umount 导致的退出
			if ok := errors.As(err, &exitError); ok {
				if waitStatus, ok := exitError.Sys().(syscall.WaitStatus); ok && waitStatus.ExitStatus() == meta.UmountCode {
					logger.Errorf("received umount exit code")
					// 执行最后的清理并彻底退出
					_ = doUmount(mp, true)
					return nil
				}
			}
			if fuseFd < 0 {
				logger.Info("transfer FUSE session to others")
				return nil
			}
			logger.Errorf("mount process %d: %s, will restart in 1 second", mountPid, err)
			time.Sleep(time.Second)
		}
	}
}

func getNobodyUIDGID() (uint32, uint32) {
	var uid, gid uint32 = 65534, 65534
	if u, err := user.Lookup("nobody"); err == nil {
		nobody, err := strconv.ParseUint(u.Uid, 10, 32)
		if err != nil {
			logger.Fatalf("invalid uid: %s", u.Uid)
		}
		uid = uint32(nobody)
	}
	if g, err := user.LookupGroup("nogroup"); err == nil {
		nogroup, err := strconv.ParseUint(g.Gid, 10, 32)
		if err != nil {
			logger.Fatalf("invalid gid: %s", g.Gid)
		}
		gid = uint32(nogroup)
	}
	return uid, gid
}

func parseUIDGID(input string, defaultUid uint32, defaultGid uint32) (uint32, uint32) {
	ss := strings.SplitN(strings.TrimSpace(input), ":", 2)
	uid, gid := defaultUid, defaultGid
	if ss[0] != "" {
		u, err := strconv.ParseUint(ss[0], 10, 32)
		if err != nil {
			logger.Fatalf("invalid uid: %s", ss[0])
		}
		uid = uint32(u)
		if uid == 0 {
			logger.Warnf("Can't map uid as 0, use %d instead", defaultUid)
			uid = defaultUid
		}
	}
	if len(ss) == 2 && ss[1] != "" {
		g, err := strconv.ParseUint(ss[1], 10, 32)
		if err != nil {
			logger.Fatalf("invalid gid: %s", ss[1])
		}
		gid = uint32(g)
		if gid == 0 {
			logger.Warnf("Can't map gid as 0, use %d instead", defaultGid)
			gid = defaultGid
		}
	}
	return uid, gid
}

// mountMain 函数是进入挂载运行状态前的最后一道关卡。它的核心职责是：从命令行解析 VFS 相关的性能参数，校验内核兼容性，处理用户权限映射（Squash），并最终启动 FUSE 服务。
func mountMain(v *vfs.VFS, c *cli.Context) {
	// 如果是 root 用户运行，尝试禁用 Linux 的 updatedb
	if os.Getuid() == 0 {
		disableUpdatedb()
	}
	// 将用户通过命令行传入的缓存时间（如 1s）转换并存入配置对象。这些参数决定了内核在多长时间内不再询问 JuiceFS 客户端而直接使用本地缓存。
	conf := v.Conf
	conf.AttrTimeout = utils.Duration(c.String("attr-cache"))
	conf.EntryTimeout = utils.Duration(c.String("entry-cache"))
	conf.DirEntryTimeout = utils.Duration(c.String("dir-entry-cache"))
	conf.NegEntryTimeout = utils.Duration(c.String("negative-entry-cache"))
	conf.ReaddirCache = c.Bool("readdir-cache")
	major, minor := utils.GetKernelVersion()
	if conf.ReaddirCache {
		// 逻辑：Readdir 缓存依赖属性缓存
		if conf.AttrTimeout == 0 {
			logger.Warnf("readdir-cache is enabled without attr-cache, it's performance may be affected")
		}
		// 逻辑：Linux 内核 4.20 之后才较好地支持目录项缓存
		if major < 4 || (major == 4 && minor < 20) {
			logger.Warnf("readdir-cache requires kernel version 4.20 or higher, current version: %d.%d", major, minor)
		}
		// 逻辑：分布式一致性预警
		if conf.Meta.SkipDirMtime > 0 {
			logger.Warnf("When both readdir-cache and skip-dir-mtime are enabled, ignoring mtime may disable readdir refreshes on other nodes")
		}
	}
	// 逻辑：负向缓存（文件不存在的缓存）在旧内核中可能导致并发 mkdir 失败
	if conf.NegEntryTimeout > 0 && (major < 5 || (major == 5 && minor < 11)) {
		logger.Warnf("On kernel versions below 5.11 (current: %d.%d), negative-entry-cache may cause concurrent check-then-create operations (e.g. mkdir -p) to fail in a distributed environment", major, minor)
	}
	// 决定是否在内核中进行权限检查。开启此项通常是为了让 JuiceFS 在应用层而非内核层处理更复杂的权限逻辑。
	conf.NonDefaultPermission = c.Bool("non-default-permission")
	rootSquash := c.String("root-squash")
	allSquash := c.String("all-squash")
	if allSquash != "" || rootSquash != "" {
		// 获取系统中 nobody 用户的 ID
		nobodyUid, nobodyGid := getNobodyUIDGID()
		// all-squash takes precedence over root-squash
		// 将所有访问者的请求都视为同一个匿名用户，常用于简化共享权限。
		// 禁止以 root 身份操作远程文件系统，将 root 映射为普通匿名用户，提升安全性。
		if allSquash != "" {
			// 必须关闭内核权限检查，否则映射无法生效
			conf.NonDefaultPermission = true // disable kernel permission check
			uid, gid := parseUIDGID(allSquash, nobodyUid, nobodyGid)
			conf.AllSquash = &vfs.AnonymousAccount{Uid: uid, Gid: gid}
			logger.Infof("Map all uid/gid to %d/%d by setting all-squash", uid, gid)
		} else { // rootSquash != ""
			uid, gid := parseUIDGID(rootSquash, nobodyUid, nobodyGid)
			conf.RootSquash = &vfs.AnonymousAccount{Uid: uid, Gid: gid}
			logger.Infof("Map root uid/gid 0 to %d/%d by setting root-squash", uid, gid)
		}
	}
	logger.Infof("Mounting volume %s at %s ...", conf.Format.Name, conf.Meta.MountPoint)
	// 真正的挂载点生命线。它会启动 FUSE 通信循环，挂接内核的请求流。
	err := fuse.Serve(v, c.String("o"), c.Bool("enable-xattr"), c.Bool("enable-ioctl"))
	if err != nil {
		logger.Fatalf("fuse: %s", err)
	}
}
