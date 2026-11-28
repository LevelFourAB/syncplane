package upstream_test

import (
	"context"
	"errors"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	todov1 "github.com/levelfourab/syncplane/engine/gen/example/todo/v1"
	syncplanev1 "github.com/levelfourab/syncplane/engine/gen/syncplane/v1"
	"github.com/levelfourab/syncplane/engine/query"
	"github.com/levelfourab/syncplane/engine/upstream"
)

var _ = Describe("WaitCaughtUp", func() {
	var (
		o   *origin
		n   *local
		ctx context.Context
	)
	completed := &syncplanev1.Subscription{Entity: "todo", Predicate: query.Eq("completed", true)}

	BeforeEach(func() {
		ctx = context.Background()
		o = newOrigin()
		o.put(&todov1.Todo{Id: "t1", Title: "open"}, &todov1.Todo{Id: "t2", Title: "done", Completed: true})
		n = newLocal(o, nil)
	})

	wait := func(d time.Duration) error {
		wctx, cancel := context.WithTimeout(ctx, d)
		defer cancel()
		return n.link.WaitCaughtUp(wctx, ws)
	}

	// waitAsync starts a wait in the background and returns its result
	// channel.
	waitAsync := func(wctx context.Context) chan error {
		done := make(chan error, 1)
		go func() { done <- n.link.WaitCaughtUp(wctx, ws) }()
		return done
	}

	It("returns once the first snapshot of an added workspace is local", func() {
		Expect(n.link.AddWorkspace(ctx, ws)).To(Succeed())
		Expect(wait(10 * time.Second)).To(Succeed())
		Expect(n.todo("t1")).NotTo(BeNil())
		Expect(n.todo("t2")).NotTo(BeNil())
	})

	It("returns once the rows a wider scope admits are local", func() {
		Expect(n.link.AddWorkspace(ctx, ws, completed)).To(Succeed())
		Expect(wait(10 * time.Second)).To(Succeed())
		Expect(n.todo("t2")).NotTo(BeNil())
		Expect(n.todo("t1")).To(BeNil())

		Expect(n.link.SetSubscriptions(ctx, ws)).To(Succeed())
		Expect(wait(10 * time.Second)).To(Succeed())
		Expect(title(n.todo("t1"))).To(Equal("open"))
	})

	It("keeps waiting while the origin cannot be read, and returns after the rows arrive", func() {
		Expect(n.link.AddWorkspace(ctx, ws, completed)).To(Succeed())
		Expect(wait(10 * time.Second)).To(Succeed())

		n.part.blockReads.Store(true)
		Expect(n.link.SetSubscriptions(ctx, ws)).To(Succeed())
		done := waitAsync(ctx)
		Eventually(func() upstream.State { return n.status().State }).Should(Equal(upstream.StateOffline))
		Consistently(done, "300ms").ShouldNot(Receive())
		Expect(n.todo("t1")).To(BeNil())

		n.part.blockReads.Store(false)
		Eventually(done).Should(Receive(Succeed()))
		Expect(title(n.todo("t1"))).To(Equal("open"))
	})

	It("returns at once when the workspace is caught up", func() {
		n.add()
		n.flush()
		start := time.Now()
		Expect(wait(time.Second)).To(Succeed())
		Expect(time.Since(start)).To(BeNumerically("<", 100*time.Millisecond))
	})

	It("returns the context's error when the context ends first", func() {
		n.add()
		n.flush()
		n.part.blockReads.Store(true)
		Expect(n.link.SetSubscriptions(ctx, ws, completed)).To(Succeed())
		Expect(wait(200 * time.Millisecond)).To(MatchError(context.DeadlineExceeded))

		cctx, cancel := context.WithCancel(ctx)
		done := waitAsync(cctx)
		cancel()
		Eventually(done).Should(Receive(MatchError(context.Canceled)))
	})

	It("returns ErrNotLinked for a workspace the link does not sync", func() {
		Expect(n.link.WaitCaughtUp(ctx, "other")).To(MatchError(upstream.ErrNotLinked))
	})

	It("returns ErrNotLinked when the workspace is removed while it waits", func() {
		n.add()
		n.flush()
		n.part.blockReads.Store(true)
		Expect(n.link.SetSubscriptions(ctx, ws, completed)).To(Succeed())
		done := waitAsync(ctx)
		Consistently(done, "100ms").ShouldNot(Receive())
		Expect(n.link.RemoveWorkspace(ctx, ws, upstream.RemoveOptions{})).To(Succeed())
		Eventually(done).Should(Receive(MatchError(upstream.ErrNotLinked)))
	})

	It("returns ErrNotStarted before Start", func() {
		link, err := upstream.New(n.config())
		Expect(err).NotTo(HaveOccurred())
		Expect(link.WaitCaughtUp(ctx, ws)).To(MatchError(upstream.ErrNotStarted))
	})

	It("returns ErrClosed when the link closes while it waits, and after", func() {
		n.add()
		n.flush()
		n.part.blockReads.Store(true)
		Expect(n.link.SetSubscriptions(ctx, ws, completed)).To(Succeed())
		done := waitAsync(ctx)
		Consistently(done, "100ms").ShouldNot(Receive())
		Expect(n.link.Close()).To(Succeed())
		Eventually(done).Should(Receive(MatchError(upstream.ErrClosed)))
		Expect(n.link.WaitCaughtUp(ctx, ws)).To(MatchError(upstream.ErrClosed))
	})

	It("returns ErrRevoked when the origin revokes the workspace while it waits", func() {
		n.add()
		n.flush()
		n.part.blockReads.Store(true)
		Expect(n.link.SetSubscriptions(ctx, ws, completed)).To(Succeed())
		done := waitAsync(ctx)
		Consistently(done, "100ms").ShouldNot(Receive())
		Expect(o.srv.DeleteWorkspace(ctx, ws)).To(Succeed())
		n.part.blockReads.Store(false)
		Eventually(done).Should(Receive(MatchError(upstream.ErrRevoked)))
		Expect(n.link.WaitCaughtUp(ctx, ws)).To(MatchError(upstream.ErrRevoked))
	})

	It("returns the failure of a workspace whose link state was deleted", func() {
		n.add()
		n.flush()
		Expect(n.srv.DeleteWorkspace(ctx, ws)).To(Succeed())
		o.put(&todov1.Todo{Id: "t3", Title: "arrives after the deletion"})
		Eventually(func() upstream.State { return n.status().State }).Should(Equal(upstream.StateFailed))
		err := n.link.WaitCaughtUp(ctx, ws)
		Expect(errors.Is(err, upstream.ErrNotLinked)).To(BeTrue(), "%v", err)
	})
})
