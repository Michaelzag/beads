package eventprovenance

import "testing"

func TestCanonicalPayload(t *testing.T) {
	const (
		database  = "beads_project"
		projectID = "6ae0edb5-e8a9-4232-9d88-7c36d12f556c"
		eventID   = "11c229a8-fccc-48c7-b1dd-09347bb04c03"
		createdAt = "2026-12-06 02:03:04"
	)
	evt := Event{
		IssueID: "bd-123", Type: "updated", Actor: "A&B",
		OldValue: nil, NewValue: String(""), Comment: String("café\r\n<note>\u2028"),
	}
	got, err := canonicalPayload(database, projectID, 9007199254740993, eventID, evt, createdAt)
	if err != nil {
		t.Fatal(err)
	}
	want := "atlas-bd-event-provenance:v1\x00" + `["beads_project","6ae0edb5-e8a9-4232-9d88-7c36d12f556c",9007199254740993,1,"11c229a8-fccc-48c7-b1dd-09347bb04c03","bd-123","updated","A\u0026B",null,"","café\r\n\u003cnote\u003e\u2028","2026-12-06 02:03:04"]`
	if string(got) != want {
		t.Fatalf("canonical payload = %q, want %q", got, want)
	}

	evt.OldValue = String("")
	evt.NewValue = nil
	changed, err := canonicalPayload(database, projectID, 9007199254740993, eventID, evt, createdAt)
	if err != nil {
		t.Fatal(err)
	}
	if string(changed) == string(got) {
		t.Fatal("null and empty payloads canonicalized identically")
	}
}

func TestCanonicalPayloadRejectsInvalidUTF8(t *testing.T) {
	evt := Event{IssueID: "bd-123", Type: "updated", Actor: "actor", Comment: String("\xff")}
	if _, err := canonicalPayload("database", "project", 1, "event", evt, "2026-12-06 02:03:04"); err == nil {
		t.Fatal("invalid UTF-8 canonicalized without error")
	}
}
