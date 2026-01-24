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
	"context"
	"io"
	"time"
)

type Object interface {
	Key() string
	Size() int64
	Mtime() time.Time
	IsDir() bool
	IsSymlink() bool
	StorageClass() string
}

type obj struct {
	key   string
	size  int64
	mtime time.Time
	isDir bool
	sc    string
}

func (o *obj) Key() string          { return o.key }
func (o *obj) Size() int64          { return o.size }
func (o *obj) Mtime() time.Time     { return o.mtime }
func (o *obj) IsDir() bool          { return o.isDir }
func (o *obj) IsSymlink() bool      { return false }
func (o *obj) StorageClass() string { return o.sc }

type MultipartUpload struct {
	MinPartSize int
	MaxCount    int
	UploadID    string
}

type Part struct {
	Num  int
	Size int
	ETag string
}

type PendingPart struct {
	Key      string
	UploadID string
	Created  time.Time
}

type Limits struct {
	IsSupportMultipartUpload bool
	IsSupportUploadPartCopy  bool
	MinPartSize              int
	MaxPartSize              int64
	MaxPartCount             int
}

// ObjectStorage is the interface for object storage.
// all of these API should be idempotent.
// 定义了 JuiceFS 与底层数据存储系统（如 Amazon S3, 阿里云 OSS, Google Cloud Storage, 甚至本地文件系统）进行交互的标准方式。
// JuiceFS 采用了**“元数据”与“数据”分离**的架构。
// meta.Engine（之前解读的内容）负责管理元数据（文件树、权限等）。
// ObjectStorage 负责管理实际的数据内容。
// 核心作用是将文件切分后的“块”（Chunks）持久化到对象存储中。通过定义这个标准接口，JuiceFS 实现了对几十种存储服务的兼容。
// 代码注释特别强调了 “idempotent”（幂等性），这意味着多次执行同一个操作（如删除同一个 Key）应该产生相同的结果，不会导致系统报错或状态异常。
type ObjectStorage interface {
	// Description of the object storage.
	// 返回存储系统的描述。
	// 通常返回存储类型和 Bucket 名称（如 "s3://my-bucket/"），用于日志记录和调试。
	String() string
	// Limits of the object storage.
	// 获取当前存储系统的能力限制。
	// 返回对象大小上限、分片数量上限等，帮助 JuiceFS 调整上传策略。
	Limits() Limits
	// Create the bucket if not existed.
	// 创建存储桶（Bucket）
	// 如果指定的 Bucket 不存在，JuiceFS 会尝试初始化它。
	Create(ctx context.Context) error
	// Get the data for the given object specified by key.
	// 读取对象数据。
	// 支持范围读取（Range Read），通过 off（偏移量）和 limit（长度）只拉取文件的一部分。这对于大文件的随机读取至关重要。
	Get(ctx context.Context, key string, off, limit int64, getters ...AttrGetter) (io.ReadCloser, error)
	// Put data read from a reader to an object specified by key.
	// 上传对象数据。
	// 将从 io.Reader 流式读取的数据写入指定的 key。
	Put(ctx context.Context, key string, in io.Reader, getters ...AttrGetter) error
	// Copy an object from src to dst.
	// 对象间的服务端复制。
	// 在存储系统内部将 src 复制到 dst，避免了数据先下载再上传的流量消耗。
	Copy(ctx context.Context, dst, src string) error
	// Delete a object.
	// 删除指定的对象。
	// JuiceFS 的异步清理逻辑最终会调用此方法。
	Delete(ctx context.Context, key string, getters ...AttrGetter) error

	// Head returns some information about the object or an error if not found.
	// 获取对象的元信息。
	// 不读取内容，只返回对象的大小、修改时间等（类似于 Linux 的 stat）。
	Head(ctx context.Context, key string) (Object, error)
	// List returns a list of objects using ListObjectV2.
	// 分页列出对象。
	// 通过 prefix 过滤，常用于目录遍历或后台清理任务。
	List(ctx context.Context, prefix, startAfter, token, delimiter string, limit int64, followLink bool) ([]Object, bool, string, error)
	// ListAll returns all the objects as a channel.
	// 流式列出所有对象。
	// 返回一个 channel，允许调用者以流式方式处理海量对象，避免一次性加载导致的内存压力
	ListAll(ctx context.Context, prefix, marker string, followLink bool) (<-chan Object, error)

	// CreateMultipartUpload starts to upload a large object part by part.
	// 初始化分片上传任务。
	// 告诉存储系统：“我要开始上传一个大文件了”，系统返回一个 uploadID。
	CreateMultipartUpload(ctx context.Context, key string) (*MultipartUpload, error)
	// UploadPart upload a part of an object.
	// 上传其中的一个分片。
	//num 是分片编号，body 是具体的数据。
	UploadPart(ctx context.Context, key string, uploadID string, num int, body []byte) (*Part, error)
	// UploadPartCopy Uploads a part by copying data from an existing object as data source.
	// 通过复制现有对象的部分数据来填充一个分片。
	// 这在处理文件修改（如 Compaction）时非常高效。
	UploadPartCopy(ctx context.Context, key string, uploadID string, num int, srcKey string, off, size int64) (*Part, error)
	// AbortUpload abort a multipart upload.
	// 取消分片上传。
	// 停止任务并清理已经上传的部分，防止占用存储空间和产生费用。
	AbortUpload(ctx context.Context, key string, uploadID string)
	// CompleteUpload finish a multipart upload.
	// 完成分片上传。
	// 告诉存储系统按 parts 列表中的顺序合并所有分片，正式生成最终对象。
	CompleteUpload(ctx context.Context, key string, uploadID string, parts []*Part) error
	// ListUploads lists existing multipart uploads.
	// 列出当前正在进行的（未完成的）分片上传任务
	// 用于排查和清理残留的临时数据。
	ListUploads(ctx context.Context, marker string) ([]*PendingPart, string, error)
}

type Shutdownable interface {
	Shutdown()
}

func Shutdown(o ObjectStorage) {
	fn := func(o ObjectStorage) {
		if s, ok := o.(Shutdownable); ok {
			s.Shutdown()
		}
	}

	switch o := o.(type) {
	case *encrypted:
		fn(o.ObjectStorage)
	case *withPrefix:
		fn(o.os)
	case *sharded:
		for _, s := range o.stores {
			fn(s)
		}
	default:
		fn(o)
	}
}
