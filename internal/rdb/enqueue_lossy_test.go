// Copyright 2020 Kentaro Hibino. All rights reserved.
// Use of this source code is governed by a MIT license
// that can be found in the LICENSE file.

package rdb

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/hibiken/asynq/internal/base"
	"github.com/hibiken/asynq/internal/errors"
	h "github.com/hibiken/asynq/internal/testutil"
	"github.com/redis/go-redis/v9"
)

var lossyEnqueueTests = []struct {
	desc    string
	script  *redis.Script
	enqueue func(ctx context.Context, r *RDB, msg *base.TaskMessage) error
	// error for a second task with the same ID and content
	wantErr error
}{
	{"Enqueue", enqueueCmd, func(ctx context.Context, r *RDB, msg *base.TaskMessage) error {
		return r.Enqueue(ctx, msg)
	}, errors.ErrTaskIdConflict},
	{"EnqueueUnique", enqueueUniqueCmd, func(ctx context.Context, r *RDB, msg *base.TaskMessage) error {
		return r.EnqueueUnique(ctx, msg, time.Minute)
	}, errors.ErrDuplicateTask},
	{"Schedule", scheduleCmd, func(ctx context.Context, r *RDB, msg *base.TaskMessage) error {
		return r.Schedule(ctx, msg, time.Now().Add(time.Hour))
	}, errors.ErrTaskIdConflict},
	{"ScheduleUnique", scheduleUniqueCmd, func(ctx context.Context, r *RDB, msg *base.TaskMessage) error {
		return r.ScheduleUnique(ctx, msg, time.Now().Add(time.Hour), time.Minute)
	}, errors.ErrDuplicateTask},
	{"AddToGroup", addToGroupCmd, func(ctx context.Context, r *RDB, msg *base.TaskMessage) error {
		return r.AddToGroup(ctx, msg, "group")
	}, errors.ErrTaskIdConflict},
	{"AddToGroupUnique", addToGroupUniqueCmd, func(ctx context.Context, r *RDB, msg *base.TaskMessage) error {
		return r.AddToGroupUnique(ctx, msg, "group", time.Minute)
	}, errors.ErrDuplicateTask},
}

func newUniqueMessage() *base.TaskMessage {
	return &base.TaskMessage{
		ID:        uuid.NewString(),
		Type:      "task",
		Queue:     "default",
		UniqueKey: base.UniqueKey("default", "task", nil),
	}
}

func countTasks(t *testing.T, r *RDB) int {
	t.Helper()
	info, err := r.CurrentStats("default")
	if err != nil {
		t.Fatal(err)
	}
	return info.Size
}

func TestEnqueueLostReply(t *testing.T) {
	for _, tc := range lossyEnqueueTests {
		t.Run(tc.desc, func(t *testing.T) {
			r, dialer := setupLossy(t, tc.script)
			msg := newUniqueMessage()

			dialer.LoseReplies(maxAttempts - 1)
			if err := tc.enqueue(t.Context(), r, msg); err != nil {
				t.Errorf("returned error for a task that is in the queue: %v", err)
			}
			if got := countTasks(t, r); got != 1 {
				t.Errorf("queue has %d tasks, want 1", got)
			}

			if err := tc.enqueue(t.Context(), r, msg); !errors.Is(err, tc.wantErr) {
				t.Errorf("second call returned error %v, want %v", err, tc.wantErr)
			}
		})
	}
}

// A conflict with a task of an earlier call must still be reported.
func TestEnqueueConflictLostReply(t *testing.T) {
	for _, tc := range lossyEnqueueTests {
		t.Run(tc.desc, func(t *testing.T) {
			r, dialer := setupLossy(t, tc.script)
			msg := newUniqueMessage()
			if err := tc.enqueue(t.Context(), r, msg); err != nil {
				t.Fatal(err)
			}

			dialer.LoseReplies(maxAttempts - 1)
			if err := tc.enqueue(t.Context(), r, msg); !errors.Is(err, tc.wantErr) {
				t.Errorf("returned error %v, want %v", err, tc.wantErr)
			}
		})
	}
}

// A worker may take the task before the script runs again.
func TestEnqueueLostReplyTaskAlreadyActive(t *testing.T) {
	r, _ := setupLossy(t)
	msg := newUniqueMessage()
	keys := []string{base.TaskKey(msg.Queue, msg.ID), base.PendingKey(msg.Queue)}
	argv := []interface{}{h.MustMarshal(t, msg), msg.ID, time.Now().UnixNano(), newEnqueueID()}

	for i := 0; i < 2; i++ {
		n, err := r.runScriptWithErrorCode(t.Context(), "test", enqueueCmd, keys, argv...)
		if err != nil || n != 1 {
			t.Fatalf("run %d of enqueueCmd returned %d, %v; want 1", i+1, n, err)
		}
		if i == 0 {
			if _, _, err := r.Dequeue(msg.Queue); err != nil {
				t.Fatal(err)
			}
		}
	}
	if got := h.GetPendingMessages(t, r.client, msg.Queue); len(got) != 0 {
		t.Errorf("task was added again while it is active: %v", got)
	}
}

func TestBatchEnqueueLostReply(t *testing.T) {
	r, dialer := setupLossy(t)
	items := []base.BatchEnqueueItem{
		{Msg: h.NewTaskMessage("task1", nil)},
		{Msg: h.NewTaskMessage("task2", nil), ProcessAt: time.Now().Add(time.Hour)},
	}

	dialer.LoseReplies(1)
	n, err := r.BatchEnqueue(t.Context(), items)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(items) {
		t.Errorf("BatchEnqueue returned %d, want %d", n, len(items))
	}
	if got := countTasks(t, r); got != len(items) {
		t.Errorf("queue has %d tasks, want %d", got, len(items))
	}
}
