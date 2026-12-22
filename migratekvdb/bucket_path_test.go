package migratekvdb

import "testing"

func TestBucketPathAppendMatchesNewBucketPath(t *testing.T) {
	bp := NewBucketPath([][]byte{{}}).AppendBucket([]byte("foo"))
	expected := NewBucketPath([][]byte{{}, []byte("foo")})
	if bp.StringPath != expected.StringPath {
		t.Fatalf("expected %q, got %q", expected.StringPath, bp.StringPath)
	}

	bp2 := NewBucketPath(nil).AppendBucket([]byte("root")).AppendBucket([]byte("child"))
	if bp2.StringPath != "root/child" {
		t.Fatalf("expected %q, got %q", "root/child", bp2.StringPath)
	}
}
