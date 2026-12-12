package models

type Delivery struct {
	Bucket     string
	Key        string
	Source     string
	IngestDate string
	SnapshotID string
}

type Stats struct {
	DealsIn       int
	DealsOK       int
	DealsRejected int
}

type RejectedDeal struct {
	DealID  *string  `parquet:"deal_id,optional"`
	Row     int64    `parquet:"row"`
	Reasons []string `parquet:"reasons"`
}

type Source struct {
	URI       string
	Revision  string
	VersionID string
	ETag      string
	SizeBytes int64
}

type PrepResult struct {
	ReportDate      string
	Delivery        Delivery
	Source          Source
	CuratedURI      string
	CuratedRevision ObjectRevision
	QuarantineURI   string
	Stats           Stats
}

type ObjectRevision struct {
	VersionID string
	ETag      string
}

type Callback struct {
	Empty           bool   `json:"empty_snapshot,omitempty"`
	ReportDate      string `json:"report_dttm,omitempty"`
	SnapshotID      string `json:"snapshot_id"`
	PreparedURI     string `json:"prepared_uri"`
	SourceVersionID string `json:"source_version_id,omitempty"`
	SourceETag      string `json:"source_etag,omitempty"`
}
