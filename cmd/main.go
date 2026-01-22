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
	"fmt"
	"net/http"
	_ "net/http/pprof"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"github.com/erikdubbelboer/gspt"
	"github.com/google/uuid"
	"github.com/grafana/pyroscope-go"
	_ "github.com/grafana/pyroscope-go/godeltaprof/http/pprof"
	"github.com/juicedata/juicefs/pkg/utils"
	"github.com/juicedata/juicefs/pkg/version"
	"github.com/sirupsen/logrus"
	"github.com/urfave/cli/v2"
	"go.uber.org/automaxprocs/maxprocs"
)

var logger = utils.GetLogger("juicefs")

// 存储 Pprof 调试代理监听的地址（如 127.0.0.1:6060）
var debugAgent string

// 确保在整个程序生命周期中，调试代理（HTTP Server）只被启动一次，防止端口冲突
var debugAgentOnce sync.Once

// 主要作用是构建和配置 CLI（命令行界面）框架
// 它基于 urfave/cli 库，完成了以下核心任务：
// 命令分发：定义了 JuiceFS 支持的所有子命令（如 mount, format, sync 等）
// 兼容性处理：处理从系统 mount 命令（如 /etc/fstab）调用的特殊参数格式。

func Main(args []string) error {
	// we have to call this because gspt removes all arguments
	// 调用 gspt 设置进程名称，确保在 ps 命令中能看到完整的启动命令。
	gspt.SetProcTitle(strings.Join(os.Args, " "))
	cli.VersionFlag = &cli.BoolFlag{
		Name: "version", Aliases: []string{"V"},
		Usage: "print version only",
	}
	app := &cli.App{
		Name:                 "juicefs",
		Usage:                "A POSIX file system built on Redis and object storage.",
		Version:              version.Version(),
		Copyright:            "Apache License 2.0",
		HideHelpCommand:      true, // 隐藏默认的 help 子命令，使输出更简洁
		EnableBashCompletion: true, // 加载全局通用的 Flag（如 --log-level）
		Flags:                globalFlags(),
		Commands: []*cli.Command{
			// 初始化 JuiceFS 文件系统。
			// 会在指定的元数据引擎（如 Redis, MySQL, TiKV）中创建必要的数据结构，并配置对象存储（如 S3, OSS）的信息。这是使用 JuiceFS 的第一步。
			cmdFormat(),
			// 查看或修改已存在文件系统的配置。
			// 可以在不重新格式化的情况下，动态调整存储桶访问密钥、压缩设置、配额限制等。
			cmdConfig(),
			// 配额（Quota） 是一项至关重要的管理功能。它允许管理员限制特定目录所能使用的总容量（Capacity）或文件总数（Inodes），防止某个用户或应用意外耗尽整个存储池。
			cmdQuota(),
			// 彻底销毁文件系统。
			// 删除元数据引擎中的所有数据，并可以选择是否清理对象存储中的数据块。这是一个危险操作。
			cmdDestroy(),
			// 垃圾回收。
			// 清理那些已经删除但还残留在对象存储中的过时数据块，释放存储空间。
			cmdGC(),
			// 文件系统一致性检查。
			// 扫描元数据与对象存储中的数据块，检查是否存在孤立块或丢失的数据，并尝试修复。
			cmdFsck(),
			// 从对象存储中恢复元数据。
			// 在元数据引擎彻底损坏且无备份时，通过扫描对象存储中的数据块尝试重建元数据。
			cmdRestore(),
			// 元数据的备份与恢复。
			// dump 将元数据导出为 JSON 格式；load 将备份导入到新的元数据引擎中。
			cmdDump(),
			cmdLoad(),
			cmdVersion(),
			// 查看文件系统的实时状态。
			// 显示当前有哪些客户端挂载、元数据引擎版本等信息。
			cmdStatus(),
			// 实时监控 IO 指标。
			// 类似 Linux 的 iostat，实时展示读写带宽、延迟、元数据请求次数。
			cmdStats(),
			// 记录并回放 IO 日志。
			// 捕获一段时间内的所有操作，用于分析热点文件和性能瓶颈。
			cmdProfile(),
			// 查看特定文件的详细内部信息。
			// 显示一个文件由哪些 ID 的数据块组成，存储在对象存储的什么位置。
			cmdInfo(),
			// 将 JuiceFS 挂载到本地目录。
			// 最常用的命令。它利用 FUSE 技术，让分布式存储像本地硬盘一样通过路径访问
			cmdMount(),
			// 卸载已挂载的目录。
			// 安全地断开 FUSE 连接并清理缓存。
			cmdUmount(),
			// 启动 S3 兼容网关。
			// 让 JuiceFS 变成一个 S3 服务器，其他支持 S3 协议的应用可以访问它。
			cmdGateway(),
			// 启动 WebDAV 服务器。
			// 通过 WebDAV 协议共享文件，适合跨平台的文件访问。
			cmdWebDav(),
			// 压力测试套件。
			// 分别测试文件系统整体 IO、底层对象存储性能、以及元数据操作（如创建成千上万个小文件）的性能。
			cmdBench(),
			cmdObjbench(),
			cmdMdtest(),
			// 数据预热。
			//手动将对象存储中的数据拉取到本地缓存，提高后续读取速度。
			cmdWarmup(),
			// 快速删除目录。
			// 递归删除大型目录，比传统的 rm -rf 速度更快（因为它直接在元数据层面并发处理）。
			cmdRmr(),
			// 高效的数据迁移工具。
			// 类似于 rsync，支持在 JuiceFS 与 S3、HDFS 或本地目录之间进行大规模并发数据同步。
			cmdSync(),
			cmdDebug(),
			cmdClone(),
			cmdSummary(),
			// 用于手动触发元数据的紧凑化（Compaction）处理
			cmdCompact(),
		},
	}
	// 判断当前的 JuiceFS 进程是由用户手动启动的，还是由操作系统的 mount 命令自动调用的。
	if calledViaMount(args) {
		var err error
		args, err = handleSysMountArgs(args) // 将系统 mount 的参数格式转换为 JuiceFS 的格式
		if err != nil {
			return err
		}
		if len(args) < 1 {
			args = []string{"mount", "--help"}
		}
	}
	// reorderOptions：这是一个自定义辅助函数。urfave/cli 库对 Flag 的位置比较敏感，这个函数负责把全局 Flag 和子命令 Flag 放到正确的位置，提高用户输入的容错性。
	// app.Run：程序的心脏开始跳动。它解析最终的 args，匹配对应的子命令（如 mount），并执行该命令对应的 Action 函数。
	err := app.Run(reorderOptions(app, args))
	if errno, ok := err.(syscall.Errno); ok && errno == 0 {
		err = nil
	}
	return err
}

// 主要目的是判断：当前的 JuiceFS 进程是由用户手动启动的，还是由操作系统的 mount 命令自动调用的。
func calledViaMount(args []string) bool {
	// 检查操作系统中是否已经设置了名为 CALL_VIA_MOUNT 的环境变量。
	// 如果这个变量不为空，说明在之前的逻辑中（或者是父进程中）已经确认了这是挂载调用。
	if os.Getenv("CALL_VIA_MOUNT") != "" {
		return true
	}
	// 检查命令行参数的第 0 个元素（即当前执行程序的路径或名称）是否以 /mount.juicefs 结尾。
	// 在 Linux 系统中，如果你想让 mount -t juicefs 能够工作，通常需要一个名为 /sbin/mount.juicefs 的软链接指向 juicefs 二进制文件。
	//当系统执行挂载时，它实际调用的路径就是这个以 mount.juicefs 结尾的文件
	if strings.HasSuffix(args[0], "/mount.juicefs") {
		os.Setenv("CALL_VIA_MOUNT", "1")
		return true
	}
	return false
}

// 核心作用是：将 Linux 标准挂载参数格式“翻译”成 JuiceFS 能够理解的命令行格式。
// 结果示例：将 mount.juicefs redis://localhost /mnt -o attrcacheto=5,no-usage-report 转换成 juicefs mount -d --attr-cache=5 --no-usage-report redis://localhost /mnt。
func handleSysMountArgs(args []string) ([]string, error) {
	// Linux mount 选项通常不带连字符（如 attrcacheto），但 JuiceFS 的参数使用连字符（如 attr-cache）。这里负责这两者之间的转换。
	optionToCmdFlag := map[string]string{
		"attrcacheto":     "attr-cache",
		"entrycacheto":    "entry-cache",
		"direntrycacheto": "dir-entry-cache",
	}
	// 构建新的参数切片，默认添加 mount -d。-d 表示后台运行（daemon），因为通过系统挂载时通常需要后台模式。
	newArgs := []string{"juicefs", "mount", "-d"}
	if len(args) < 3 {
		return nil, nil
	}
	mountOptions := args[3:]
	// 定义需要忽略的 Linux 系统原生选项，这些选项对 JuiceFS 逻辑无意义。
	sysOptions := []string{"_netdev", "nofail", "rw", "defaults", "remount"}
	// 用于收集那些既不是 JuiceFS 参数、也不是系统参数，需要透传给底层 FUSE 的选项。
	fuseOptions := make([]string, 0, 20)
	cmdFlagsLookup := make(map[string]bool, 20)
	// 遍历 JuiceFS 支持的所有参数，存入 Map 中以便快速查询。它还会记录这个参数是否为“布尔类型”（BoolFlag），这决定了后面解析时是否需要带值。
	for _, f := range append(cmdMount().Flags, globalFlags()...) {
		for _, name := range f.Names() {
			if len(name) > 1 {
				_, cmdFlagsLookup[name] = f.(*cli.BoolFlag)
			}
		}
	}

	parseFlag := false
	for _, option := range mountOptions {
		if option == "-o" {
			parseFlag = true
			continue
		}
		if !parseFlag {
			continue
		}

		opts := strings.Split(option, ",")
		for _, opt := range opts {
			opt = strings.TrimSpace(opt)
			// 过滤掉不需要处理的干扰项。
			if opt == "" || opt == "background" || utils.StringContains(sysOptions, opt) {
				continue
			}
			// Lower case option name is preferred, but if it's the same as flag name, we also accept it
			// 处理 key=value 格式的选项。
			// 优先匹配 optionToCmdFlag（转换名称）。
			// 其次匹配 cmdFlagsLookup（确认是 JuiceFS 参数）
			// 都不匹配则放入 fuseOptions（交给 FUSE 层）。
			if strings.Contains(opt, "=") {
				fields := strings.SplitN(opt, "=", 2)
				if flagName, ok := optionToCmdFlag[fields[0]]; ok {
					newArgs = append(newArgs, fmt.Sprintf("--%s=%s", flagName, fields[1]))
				} else if _, ok := cmdFlagsLookup[fields[0]]; ok {
					newArgs = append(newArgs, fmt.Sprintf("--%s=%s", fields[0], fields[1]))
				} else {
					fuseOptions = append(fuseOptions, opt)
				}
			} else if flagName, ok := optionToCmdFlag[opt]; ok {
				newArgs = append(newArgs, fmt.Sprintf("--%s", flagName))
			} else if isBool, ok := cmdFlagsLookup[opt]; ok {
				if !isBool {
					return nil, fmt.Errorf("option %s requires a value", opt)
				}
				newArgs = append(newArgs, fmt.Sprintf("--%s", opt))
				if opt == "debug" {
					fuseOptions = append(fuseOptions, opt)
				}
			} else {
				fuseOptions = append(fuseOptions, opt)
			}
		}

		parseFlag = false
	}
	// 将收集到的 fuseOptions 重新封装成 -o 参数。
	if len(fuseOptions) > 0 {
		newArgs = append(newArgs, "-o", strings.Join(fuseOptions, ","))
	}
	newArgs = append(newArgs, args[1], args[2])
	logger.Debug("Parsed mount args: ", strings.Join(newArgs, " "))
	return newArgs, nil
}

func isFlag(flags []cli.Flag, option string) (bool, bool) {
	if !strings.HasPrefix(option, "-") {
		return false, false
	}
	// --V or -v work the same
	option = strings.TrimLeft(option, "-")
	for _, flag := range flags {
		_, isBool := flag.(*cli.BoolFlag)
		for _, name := range flag.Names() {
			if option == name || strings.HasPrefix(option, name+"=") {
				return true, !isBool && !strings.Contains(option, "=")
			}
		}
	}
	return false, false
}

func reorderOptions(app *cli.App, args []string) []string {
	var newArgs = []string{args[0]}
	var others []string
	globalFlags := append(app.Flags, cli.VersionFlag)
	for i := 1; i < len(args); i++ {
		option := args[i]
		if ok, hasValue := isFlag(globalFlags, option); ok {
			newArgs = append(newArgs, option)
			if hasValue {
				i++
				if i >= len(args) {
					logger.Fatalf("option %s requires value", option)
				}
				newArgs = append(newArgs, args[i])
			}
		} else {
			others = append(others, option)
		}
	}
	// no command
	if len(others) == 0 {
		return newArgs
	}
	cmdName := others[0]
	var cmd *cli.Command
	for _, c := range app.Commands {
		if c.Name == cmdName {
			cmd = c
			break
		}
	}
	if cmd == nil {
		// can't recognize the command, skip it
		return append(newArgs, others...)
	}

	newArgs = append(newArgs, cmdName)
	args, others = others[1:], nil
	// -h is valid for all the commands
	cmdFlags := append(cmd.Flags, cli.HelpFlag)
	for i := 0; i < len(args); i++ {
		option := args[i]
		if ok, hasValue := isFlag(cmdFlags, option); ok {
			newArgs = append(newArgs, option)
			if hasValue && len(args[i+1:]) > 0 {
				i++
				newArgs = append(newArgs, args[i])
			}
		} else {
			if strings.HasPrefix(option, "-") && !utils.StringContains(args, "--generate-bash-completion") {
				logger.Fatalf("unknown option: %s", option)
			}
			others = append(others, option)
		}
	}
	return append(newArgs, others...)
}

// Check number of positional arguments, set logger level and setup agent if needed
func setup(c *cli.Context, n int) {
	setup0(c, n, n)
}

func setup0(c *cli.Context, min, max int) {
	if c.NArg() < min {
		fmt.Printf("ERROR: This command requires at least %d arguments\n", min)
		fmt.Printf("USAGE:\n   juicefs %s [command options] %s\n", c.Command.Name, c.Command.ArgsUsage)
		os.Exit(1)
	} else if max > 0 && c.NArg() > max {
		fmt.Printf("ERROR: This command accept at most %d arguments but got %+v\n", max, c.Args().Slice())
		fmt.Printf("USAGE:\n   juicefs %s [command options] %s\n", c.Command.Name, c.Command.ArgsUsage)
		logger.Exit(1)
	}

	switch c.String("log-level") {
	case "trace":
		utils.SetLogLevel(logrus.TraceLevel)
	case "debug":
		utils.SetLogLevel(logrus.DebugLevel)
	case "info":
		utils.SetLogLevel(logrus.InfoLevel)
	case "warn":
		utils.SetLogLevel(logrus.WarnLevel)
	case "error":
		utils.SetLogLevel(logrus.ErrorLevel)
	case "fatal":
		utils.SetLogLevel(logrus.FatalLevel)
	case "panic":
		utils.SetLogLevel(logrus.PanicLevel)
	default:
		if c.Bool("trace") {
			utils.SetLogLevel(logrus.TraceLevel)
		} else if c.Bool("verbose") {
			utils.SetLogLevel(logrus.DebugLevel)
		} else if c.Bool("quiet") {
			utils.SetLogLevel(logrus.WarnLevel)
		} else {
			utils.SetLogLevel(logrus.InfoLevel)
		}
	}
	if c.Bool("no-color") {
		utils.DisableLogColor()
	}
	// set the correct value when it runs inside container
	if undo, err := maxprocs.Set(maxprocs.Logger(logger.Debugf)); err != nil {
		undo()
	}

	logID := c.String("log-id")
	if logID != "" {
		if logID == "random" {
			logID = uuid.New().String()
		}
		utils.SetLogID("[" + logID + "] ")
	}

	if !c.Bool("no-agent") {
		go debugAgentOnce.Do(func() {
			for port := 6060; port < 6100; port++ {
				debugAgent = fmt.Sprintf("127.0.0.1:%d", port)
				logger.Debugf("Debug agent listening on %s", debugAgent)
				_ = http.ListenAndServe(debugAgent, nil)
			}
		})
	}

	if c.IsSet("pyroscope") {
		tags := make(map[string]string)
		appName := fmt.Sprintf("juicefs.%s", c.Command.Name)
		if c.Command.Name == "mount" {
			tags["mountpoint"] = c.Args().Get(1)
		}
		if hostname, err := os.Hostname(); err == nil {
			tags["hostname"] = hostname
		}
		tags["pid"] = strconv.Itoa(os.Getpid())
		tags["version"] = version.Version()

		types := []pyroscope.ProfileType{pyroscope.ProfileCPU, pyroscope.ProfileInuseObjects, pyroscope.ProfileAllocObjects,
			pyroscope.ProfileInuseSpace, pyroscope.ProfileAllocSpace, pyroscope.ProfileGoroutines, pyroscope.ProfileMutexCount,
			pyroscope.ProfileMutexDuration, pyroscope.ProfileBlockCount, pyroscope.ProfileBlockDuration}
		if _, err := pyroscope.Start(pyroscope.Config{
			ApplicationName: appName,
			ServerAddress:   c.String("pyroscope"),
			Logger:          logger,
			Tags:            tags,
			AuthToken:       os.Getenv("PYROSCOPE_AUTH_TOKEN"),
			ProfileTypes:    types,
		}); err != nil {
			logger.Errorf("start pyroscope agent: %v", err)
		}
	}
}

func removePassword(uris ...string) {
	args := make([]string, len(os.Args))
	copy(args, os.Args)
	var idx int
	for _, uri := range uris {
		uri2 := utils.RemovePassword(uri)
		if uri2 != uri {
			for i := idx; i < len(os.Args); i++ {
				if os.Args[i] == uri {
					args[i] = uri2
					idx = i + 1
					break
				}
			}
		}
	}
	gspt.SetProcTitle(strings.Join(args, " "))
}
