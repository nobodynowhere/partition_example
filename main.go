package main

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/gofrs/uuid/v5"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// Event model - looks like any GORM model
type LogEvent struct {
	ID        uuid.UUID `gorm:"primaryKey"`
	EventType string    `gorm:"type:varchar(100);not null;index"`
	UserID    int64     `gorm:"not null;index"`
	Data      string    `gorm:"type:jsonb"`
	CreatedAt time.Time `gorm:"not null;index"`
}

type PartitionMetadata struct {
	PartitionName string
	RowCount      int64
	SizeBytes     int64
	CreatedAt     time.Time
}

type DailyStat struct {
	Date        time.Time
	EventCount  int64
	UniqueUsers int64
}

// TableName specifies the table name
func (LogEvent) TableName() string {
	return "log_events"
}

// PartitionManager handles all partition operations
type PartitionManager struct {
	db        *gorm.DB
	tableName string
}

func NewPartitionManager(db *gorm.DB, tableName string) *PartitionManager {
	return &PartitionManager{
		db:        db,
		tableName: tableName,
	}
}

// InitializePartitionedTable creates the parent table with PARTITION BY
func (pm *PartitionManager) InitializePartitionedTable() error {
	createTableSQL := `
    CREATE TABLE IF NOT EXISTS log_events (
        id UUID DEFAULT gen_random_uuid(),
        event_type VARCHAR(100) NOT NULL,
        user_id BIGINT NOT NULL,
        data JSONB,
        created_at TIMESTAMP NOT NULL,
        PRIMARY KEY (id, created_at)
    ) PARTITION BY RANGE (created_at);
    `

	if err := pm.db.Exec(createTableSQL).Error; err != nil {
		return fmt.Errorf("create partitioned table: %w", err)
	}

	// Create indexes on parent (auto-propagate to partitions)
	indexes := []string{
		"CREATE INDEX IF NOT EXISTS idx_log_events_type ON log_events(event_type);",
		"CREATE INDEX IF NOT EXISTS idx_log_events_user ON log_events(user_id);",
		"CREATE INDEX IF NOT EXISTS idx_log_events_created ON log_events(created_at);",
	}

	for _, idx := range indexes {
		if err := pm.db.Exec(idx).Error; err != nil {
			return fmt.Errorf("create index: %w", err)
		}
	}

	log.Println("Initialized partitioned table: log_events")
	return nil
}

// CreateDailyPartition creates a single daily partition
func (pm *PartitionManager) CreateDailyPartition(date time.Time) error {
	start := time.Date(date.Year(), date.Month(), date.Day(), 0, 0, 0, 0, time.UTC)
	end := start.AddDate(0, 0, 1)
	partitionName := fmt.Sprintf("%s_%s", pm.tableName, start.Format("2006_01_02"))

	// Check if partition already exists
	var count int64
	pm.db.Raw("SELECT COUNT(*) FROM pg_tables WHERE tablename = ?", partitionName).Scan(&count)

	if count > 0 {
		return nil // Already exists
	}

	createPartitionSQL := fmt.Sprintf(`
    CREATE TABLE %s PARTITION OF %s
    FOR VALUES FROM ('%s') TO ('%s');
    `, partitionName, pm.tableName, start.Format("2006-01-02"), end.Format("2006-01-02"))

	if err := pm.db.Exec(createPartitionSQL).Error; err != nil {
		return fmt.Errorf("create partition %s: %w", partitionName, err)
	}

	log.Printf("Created partition: %s", partitionName)
	return nil
}

// EnsureFuturePartitions creates partitions for upcoming days
func (pm *PartitionManager) EnsureFuturePartitions(daysAhead int) error {
	now := time.Now()

	for i := 0; i <= daysAhead; i++ {
		targetDate := now.AddDate(0, 0, i)
		if err := pm.CreateDailyPartition(targetDate); err != nil {
			return err
		}
	}

	return nil
}

// GetPartitionInfo returns metadata about all partitions
func (pm *PartitionManager) GetPartitionInfo() ([]PartitionMetadata, error) {
	query := `
    SELECT 
        child.relname AS partition_name,
        COALESCE(pg_stat_get_live_tuples(child.oid), 0) AS row_count,
        pg_total_relation_size(child.oid) AS size_bytes,
        obj_description(child.oid, 'pg_class')::timestamp AS created_at
    FROM pg_inherits
    JOIN pg_class parent ON pg_inherits.inhparent = parent.oid
    JOIN pg_class child ON pg_inherits.inhrelid = child.oid
    WHERE parent.relname = ?
    ORDER BY child.relname;
    `

	var metadata []PartitionMetadata
	err := pm.db.Raw(query, pm.tableName).Scan(&metadata).Error
	return metadata, err
}

// ArchivePartitionsOlderThan detaches partitions older than specified duration
func (pm *PartitionManager) ArchivePartitionsOlderThan(retentionDays int) error {
	cutoffDate := time.Now().AddDate(0, 0, -retentionDays)
	cutoffPartition := fmt.Sprintf("%s_%s", pm.tableName, cutoffDate.Format("2006_01_02"))

	// Get all partition names
	var partitions []string
	query := `
    SELECT child.relname 
    FROM pg_inherits
    JOIN pg_class parent ON pg_inherits.inhparent = parent.oid
    JOIN pg_class child ON pg_inherits.inhrelid = child.oid
    WHERE parent.relname = ?
    ORDER BY child.relname;
    `

	if err := pm.db.Raw(query, pm.tableName).Scan(&partitions).Error; err != nil {
		return err
	}

	for _, partition := range partitions {
		// Only process partitions older than cutoff
		if strings.Compare(partition, cutoffPartition) >= 0 {
			continue
		}

		// Detach partition (concurrent mode for PostgreSQL 13+)
		detachSQL := fmt.Sprintf("ALTER TABLE %s DETACH PARTITION %s CONCURRENTLY;",
			pm.tableName, partition)

		if err := pm.db.Exec(detachSQL).Error; err != nil {
			log.Printf("Warning: failed to detach %s: %v", partition, err)
			continue
		}

		log.Printf("Archived (detached) partition: %s", partition)
	}

	return nil
}

// StartMaintenanceWorker runs periodic partition maintenance
func (pm *PartitionManager) StartMaintenanceWorker(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	// Run once immediately
	if err := pm.EnsureFuturePartitions(3); err != nil {
		log.Printf("Initial partition creation error: %v", err)
	}

	for {
		select {
		case <-ticker.C:
			if err := pm.EnsureFuturePartitions(30); err != nil {
				log.Printf("Partition maintenance error: %v", err)
			}
		case <-ctx.Done():
			log.Println("Stopping partition maintenance worker")
			return
		}
	}
}

// LogEventRepository handles event CRUD operations
type LogEventRepository struct {
	db *gorm.DB
}

func NewEventRepository(db *gorm.DB) *LogEventRepository {
	return &LogEventRepository{db: db}
}

// Create inserts a new event (PostgreSQL routes to correct partition)
func (r *LogEventRepository) Create(logEvent *LogEvent) error {
	return r.db.Create(logEvent).Error
}

// CreateBatch inserts multiple events in a transaction
func (r *LogEventRepository) CreateBatch(logEvents []LogEvent) error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		return tx.CreateInBatches(logEvents, 100).Error
	})
}

// FindByDateRange queries events within date range (enables partition pruning)
func (r *LogEventRepository) FindByDateRange(start, end time.Time) ([]LogEvent, error) {
	var logEvents []LogEvent
	err := r.db.Where("created_at >= ? AND created_at < ?", start, end).
		Order("created_at DESC").
		Find(&logEvents).Error
	return logEvents, err
}

// FindByTypeAndDateRange combines filters (partition pruning on date)
func (r *LogEventRepository) FindByTypeAndDateRange(eventType string, start, end time.Time) ([]LogEvent, error) {
	var logEvents []LogEvent
	err := r.db.Where("event_type = ? AND created_at >= ? AND created_at < ?",
		eventType, start, end).
		Order("created_at DESC").
		Find(&logEvents).Error
	return logEvents, err
}

// CountByDateRange counts events in range (uses partition pruning)
func (r *LogEventRepository) CountByDateRange(start, end time.Time) (int64, error) {
	var count int64
	err := r.db.Model(&LogEvent{}).
		Where("created_at >= ? AND created_at < ?", start, end).
		Count(&count).Error
	return count, err
}

// GetDailyStats aggregates events by day
func (r *LogEventRepository) GetDailyStats(start, end time.Time) ([]DailyStat, error) {

	var stats []DailyStat
	err := r.db.Model(&LogEvent{}).
		Select("DATE(created_at) as date, COUNT(*) as event_count, COUNT(DISTINCT user_id) as unique_users").
		Where("created_at >= ? AND created_at < ?", start, end).
		Group("DATE(created_at)").
		Order("date").
		Scan(&stats).Error

	return stats, err
}

func main() {
	// Database connection
	dsn := "host=localhost user=postgres password=postgres dbname=log_events_db port=5432 sslmode=disable"
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Info),
	})
	if err != nil {
		log.Fatalf("Database connection failed: %v", err)
	}

	// Initialize partition manager
	pm := NewPartitionManager(db, "log_events")

	// Setup: Create partitioned table and initial partitions
	if err := pm.InitializePartitionedTable(); err != nil {
		log.Fatalf("Table initialization failed: %v", err)
	}

	if err := pm.EnsureFuturePartitions(6); err != nil {
		log.Fatalf("Initial partition creation failed: %v", err)
	}

	// Start maintenance worker
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go pm.StartMaintenanceWorker(ctx, 24*time.Hour)

	// Create repository
	repo := NewEventRepository(db)

	// Example: Insert events
	logEvents := []LogEvent{
		{ID: uuid.Must(uuid.NewV7()), EventType: "user.login", UserID: 1001, Data: `{"ip": "192.168.1.1"}`, CreatedAt: time.Now()},
		{ID: uuid.Must(uuid.NewV7()), EventType: "user.logout", UserID: 1001, Data: `{"duration": "3600"}`, CreatedAt: time.Now()},
		{ID: uuid.Must(uuid.NewV7()), EventType: "page.view", UserID: 1002, Data: `{"page": "/dashboard"}`, CreatedAt: time.Now()},
	}

	if err := repo.CreateBatch(logEvents); err != nil {
		log.Printf("Failed to create events: %v", err)
	} else {
		log.Printf("Created %d events", len(logEvents))
	}

	// Example: Query recent events
	since := time.Now().AddDate(0, 0, -7) // Last 7 days
	recentEvents, err := repo.FindByDateRange(since, time.Now())
	if err != nil {
		log.Printf("Query failed: %v", err)
	} else {
		log.Printf("Found %d events in last 7 days", len(recentEvents))
	}

	// Example: Get daily statistics
	start := time.Now().AddDate(0, 0, -30) // Last 30 days
	stats, err := repo.GetDailyStats(start, time.Now())
	if err != nil {
		log.Printf("Stats query failed: %v", err)
	} else {
		log.Printf("Daily stats for %d days", len(stats))
		for _, stat := range stats {
			log.Printf("  %s: %d events, %d unique users",
				stat.Date.Format("2006-01-02"), stat.EventCount, stat.UniqueUsers)
		}
	}

	// Example: Archive old partitions
	if err := pm.ArchivePartitionsOlderThan(12); err != nil {
		log.Printf("Archive failed: %v", err)
	}

	// Example: Get partition metadata
	metadata, err := pm.GetPartitionInfo()
	if err != nil {
		log.Printf("Metadata query failed: %v", err)
	} else {
		log.Println("Partition information:")
		for _, m := range metadata {
			log.Printf("  %s: %d rows, %.2f MB",
				m.PartitionName, m.RowCount, float64(m.SizeBytes)/(1024*1024))
		}
	}

	log.Println("Application running... Press Ctrl+C to stop")
	select {} // Keep running
}
