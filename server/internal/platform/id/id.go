package id

import (
	"time"
	"sync"
	"fmt"
)

const (
	epoch = 1718188800000 // 2024-06-10 00:00:00
	sequenceBits = 12
	workerBits = 5
	datacenterBits = 5

	// 生成一个低 sequenceBits 位全是 1 的掩码，用来限制序列号范围。
	sequenceMask  int64 = -1 ^ (-1 << sequenceBits)
	maxWorkerID   int64 = -1 ^ (-1 << workerBits)
	maxDatacenter int64 = -1 ^ (-1 << datacenterBits)

	workerShift = sequenceBits
	datacenterShift = sequenceBits + workerBits
	timestampShift = sequenceBits + workerBits + datacenterBits
)

// Generator 生成文档 ID 和任务 ID。 使用雪花算法把当前毫秒时间放进ID高位，防止重启后ID归零发生重复。
type Generator struct{
	mu sync.Mutex
	workerID int64
	datacenterID int64
	sequence int64
	lastTimestamp int64
}

// NewGenerator 创建一个新的 Generator, workerID 和 datacenterID 是用于标识生成器实例的唯一ID。
func NewGenerator(workerID int64, datacenterID int64) (*Generator, error) {
	if workerID > maxWorkerID || workerID < 0 {
		return nil, fmt.Errorf("worker ID must be between 0 and %d", maxWorkerID)
	}
	if datacenterID > maxDatacenter || datacenterID < 0 {
		return nil, fmt.Errorf("datacenter ID must be between 0 and %d", maxDatacenter)
	}
	return &Generator{workerID: workerID, datacenterID: datacenterID}, nil
}

// Next 返回一个新的 int64 标识，供对象路径和数据库主键使用。
func (g *Generator) Next() (int64, error) {
	g.mu.Lock()
	defer g.mu.Unlock()

	timestamp := time.Now().UnixMilli()
	if timestamp < g.lastTimestamp {
		return 0, fmt.Errorf("clock moved backwards")
	}
	if timestamp == g.lastTimestamp {
		g.sequence = (g.sequence + 1) & sequenceMask
		if g.sequence == 0 {
			for timestamp <= g.lastTimestamp {
				timestamp = time.Now().UnixMilli()
			}
		}
	} else {
		g.sequence = 0
	}
	g.lastTimestamp = timestamp

	// 将时间戳、数据中心ID、工作节点ID和序列号拼接在一起，生成一个唯一的ID。
	id := ((timestamp - epoch) << timestampShift) | (g.datacenterID << datacenterShift) | (g.workerID << workerShift) | g.sequence
	return id, nil
}
