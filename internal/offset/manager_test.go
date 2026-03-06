package offset

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestNewKafkaOffsetManager(t *testing.T) {
	// Note: This requires a Kafka consumer, so we test the interface only
	// In real tests, we'd pass a mock consumer

	// For now, just verify the interface
	var _ OffsetManager = (*kafkaOffsetManager)(nil)
}

func TestOffsetManager_Interface(t *testing.T) {
	// Verify interface is defined correctly
	var _ OffsetManager = (*MockOffsetManager)(nil)
}

// MockOffsetManager for testing
type MockOffsetManager struct {
	markProcessedFunc    func(ctx context.Context, topic string, partition int32, offset int64) error
	getLastProcessedFunc func(ctx context.Context, topic string, partition int32) (int64, error)
	commitFunc           func(ctx context.Context) error
	shouldCommitFunc     func() bool
	offsets              map[string]int64
}

func NewMockOffsetManager() *MockOffsetManager {
	return &MockOffsetManager{
		offsets: make(map[string]int64),
	}
}

func (m *MockOffsetManager) MarkProcessed(ctx context.Context, topic string, partition int32, offset int64) error {
	if m.markProcessedFunc != nil {
		return m.markProcessedFunc(ctx, topic, partition, offset)
	}
	key := makeKey(topic, partition)
	m.offsets[key] = offset
	return nil
}

func (m *MockOffsetManager) GetLastProcessed(ctx context.Context, topic string, partition int32) (int64, error) {
	if m.getLastProcessedFunc != nil {
		return m.getLastProcessedFunc(ctx, topic, partition)
	}
	key := makeKey(topic, partition)
	offset, exists := m.offsets[key]
	if !exists {
		return -1, nil
	}
	return offset, nil
}

func (m *MockOffsetManager) Commit(ctx context.Context) error {
	if m.commitFunc != nil {
		return m.commitFunc(ctx)
	}
	return nil
}

func (m *MockOffsetManager) ShouldCommit() bool {
	if m.shouldCommitFunc != nil {
		return m.shouldCommitFunc()
	}
	return true
}

func makeKey(topic string, partition int32) string {
	return topic + "-" + string(rune('0'+partition))
}

func TestMockOffsetManager(t *testing.T) {
	mock := NewMockOffsetManager()
	ctx := context.Background()

	// Mark some offsets as processed
	err := mock.MarkProcessed(ctx, "test-topic", 0, 100)
	assert.NoError(t, err)

	err = mock.MarkProcessed(ctx, "test-topic", 0, 101)
	assert.NoError(t, err)

	err = mock.MarkProcessed(ctx, "test-topic", 1, 50)
	assert.NoError(t, err)

	// Retrieve offsets
	offset, err := mock.GetLastProcessed(ctx, "test-topic", 0)
	assert.NoError(t, err)
	assert.Equal(t, int64(101), offset)

	offset, err = mock.GetLastProcessed(ctx, "test-topic", 1)
	assert.NoError(t, err)
	assert.Equal(t, int64(50), offset)

	offset, err = mock.GetLastProcessed(ctx, "non-existent", 0)
	assert.NoError(t, err)
	assert.Equal(t, int64(-1), offset)

	// Commit
	err = mock.Commit(ctx)
	assert.NoError(t, err)

	// ShouldCommit
	assert.True(t, mock.ShouldCommit())
}

func TestMockOffsetManager_MultipleTopics(t *testing.T) {
	mock := NewMockOffsetManager()
	ctx := context.Background()

	topics := []string{"topic-1", "topic-2", "topic-3"}
	partitions := []int32{0, 1, 2}

	// Mark offsets for multiple topics and partitions
	for i, topic := range topics {
		for _, partition := range partitions {
			offset := int64(i*1000) + int64(partition)
			err := mock.MarkProcessed(ctx, topic, partition, offset)
			assert.NoError(t, err)
		}
	}

	// Verify all offsets
	for i, topic := range topics {
		for _, partition := range partitions {
			expectedOffset := int64(i*1000) + int64(partition)
			offset, err := mock.GetLastProcessed(ctx, topic, partition)
			assert.NoError(t, err)
			assert.Equal(t, expectedOffset, offset)
		}
	}
}

func TestOffsetManager_ContextCancellation(t *testing.T) {
	mock := NewMockOffsetManager()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	err := mock.Commit(ctx)

	// Should handle cancelled context gracefully
	assert.NoError(t, err)
}
