package upstream_test

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	todov1 "github.com/levelfourab/syncplane/engine/gen/example/todo/v1"
	"github.com/levelfourab/syncplane/engine/upstream"
)

// traffic is what a partition counted of the link's calls to the origin.
type traffic struct{ reads, pushes, bootstraps int64 }

func (n *local) traffic() traffic {
	return traffic{n.part.reads.Load(), n.part.pushes.Load(), n.part.bootstraps.Load()}
}

var _ = Describe("Pausing a workspace", func() {
	var (
		o   *origin
		n   *local
		ctx context.Context
	)
	BeforeEach(func() {
		ctx = context.Background()
		o = newOrigin()
		n = newLocal(o, nil)
		n.add()
		n.flush()
	})

	// pause pauses the workspace and waits until the link makes no more calls
	// to the origin for it.
	pause := func() {
		GinkgoHelper()
		Expect(n.link.Pause(ctx, ws)).To(Succeed())
		Expect(n.status().State).To(Equal(upstream.StatePaused))
		Eventually(n.traffic).WithPolling(100 * time.Millisecond).Should(Equal(n.traffic()))
	}

	It("stops calls to the origin and queues local writes", func() {
		pause()
		before := n.traffic()

		rc := n.put(&todov1.Todo{Id: "t1", Title: "while paused"})
		Expect(rc.Forwarded).To(BeTrue())
		o.put(&todov1.Todo{Id: "t2", Title: "from origin"})

		Eventually(func() int { return n.status().Pending }).Should(Equal(1))
		Consistently(n.traffic).WithTimeout(300 * time.Millisecond).Should(Equal(before))
		Expect(n.todo("t2")).To(BeNil(), "an origin write does not arrive while paused")
		Expect(o.todo("t1")).To(BeNil(), "a local write is not pushed while paused")
		Expect(title(n.todo("t1"))).To(Equal("while paused"), "the local write shows locally")
		Expect(n.status().State).To(Equal(upstream.StatePaused))
	})

	It("refuses Flush, WaitCaughtUp and waits on undecided writes with ErrPaused", func() {
		pause()
		rc := n.put(&todov1.Todo{Id: "t1", Title: "while paused"})
		Expect(n.link.Flush(ctx, ws)).To(MatchError(upstream.ErrPaused))
		Expect(n.link.WaitCaughtUp(ctx, ws)).To(MatchError(upstream.ErrPaused))
		Expect(rc.Wait(ctx)).To(MatchError(upstream.ErrPaused))
		Expect(n.link.Await(ctx, ws, rc.Seq)).To(MatchError(upstream.ErrPaused))
	})

	It("returns ErrPaused to a Flush that waits when the workspace is paused", func() {
		n.part.blockPush.Store(true)
		n.put(&todov1.Todo{Id: "t1", Title: "held"})
		done := make(chan error, 1)
		go func() { done <- n.link.Flush(ctx, ws) }()
		Consistently(done).WithTimeout(100 * time.Millisecond).ShouldNot(Receive())
		Expect(n.link.Pause(ctx, ws)).To(Succeed())
		Eventually(done).Should(Receive(MatchError(upstream.ErrPaused)))
	})

	It("refuses a write-through write and commits nothing", func() {
		pause()
		_, err := n.ws().Put(upstream.WriteThrough(ctx), &todov1.Todo{Id: "t1", Title: "through"})
		Expect(err).To(MatchError(upstream.ErrPaused))
		Expect(n.todo("t1")).To(BeNil())
		Expect(n.status().Pending).To(BeZero())
	})

	It("resumes from the stored cursor and then sends the queued writes", func() {
		o.put(&todov1.Todo{Id: "t0", Title: "before pause"})
		Eventually(func() string { return title(n.todo("t0")) }).Should(Equal("before pause"))
		pause()
		rc := n.put(&todov1.Todo{Id: "t1", Title: "while paused"})
		o.put(&todov1.Todo{Id: "t2", Title: "from origin"})
		bootstraps := n.part.bootstraps.Load()

		Expect(n.link.Resume(ctx, ws)).To(Succeed())
		Expect(n.status().State).NotTo(Equal(upstream.StatePaused))
		Expect(n.link.WaitCaughtUp(ctx, ws)).To(Succeed())
		Expect(rc.Wait(ctx)).To(Succeed())
		n.flush()

		Expect(title(o.todo("t1"))).To(Equal("while paused"))
		Expect(title(n.todo("t2"))).To(Equal("from origin"))
		Expect(title(n.todo("t0"))).To(Equal("before pause"))
		Expect(n.part.bootstraps.Load()).To(Equal(bootstraps), "a resume does not take a new snapshot")
		Expect(n.status().State).To(Equal(upstream.StateLive))

		o.put(&todov1.Todo{Id: "t3", Title: "live again"})
		Eventually(func() string { return title(n.todo("t3")) }).Should(Equal("live again"))
	})

	It("stays paused across a restart", func() {
		pause()
		n.put(&todov1.Todo{Id: "t1", Title: "before restart"})
		n.restart()
		before := n.traffic()

		Expect(n.status().State).To(Equal(upstream.StatePaused))
		Expect(n.status().Pending).To(Equal(1))
		n.put(&todov1.Todo{Id: "t2", Title: "after restart"})
		Eventually(func() int { return n.status().Pending }).Should(Equal(2))
		Consistently(n.traffic).WithTimeout(300*time.Millisecond).Should(Equal(before), "Start opens no stream for a paused workspace")

		Expect(n.link.Resume(ctx, ws)).To(Succeed())
		n.flush()
		Expect(title(o.todo("t1"))).To(Equal("before restart"))
		Expect(title(o.todo("t2"))).To(Equal("after restart"))
		Expect(n.part.bootstraps.Load()).To(Equal(before.bootstraps), "a resume after a restart does not take a new snapshot")

		n.restart()
		Expect(n.status().State).NotTo(Equal(upstream.StatePaused), "a resume is stored too")
		n.flush()
	})

	It("keeps other workspaces syncing", func() {
		Expect(n.link.AddWorkspace(ctx, "ws2")).To(Succeed())
		Expect(n.link.WaitCaughtUp(ctx, "ws2")).To(Succeed())
		pause()

		_, err := n.link.Workspace("ws2").Put(ctx, &todov1.Todo{Id: "t1", Title: "other"})
		Expect(err).NotTo(HaveOccurred())
		Expect(n.link.Flush(ctx, "ws2")).To(Succeed())
		st, ok := n.link.Status("ws2")
		Expect(ok).To(BeTrue())
		Expect(st.State).To(Equal(upstream.StateLive))
		Expect(n.status().State).To(Equal(upstream.StatePaused))
	})

	It("keeps the workspace paused when it is added again", func() {
		pause()
		Expect(n.link.AddWorkspace(ctx, ws)).To(Succeed())
		Expect(n.status().State).To(Equal(upstream.StatePaused))
	})

	It("does nothing for a workspace in the state asked for", func() {
		Expect(n.link.Resume(ctx, ws)).To(Succeed())
		Expect(n.status().State).To(Equal(upstream.StateLive))
		pause()
		Expect(n.link.Pause(ctx, ws)).To(Succeed())
		Expect(n.status().State).To(Equal(upstream.StatePaused))
	})

	It("stores the state it runs in when Pause and Resume race", func() {
		for range 20 {
			done := make(chan struct{})
			go func() {
				defer close(done)
				Expect(n.link.Resume(ctx, ws)).To(Succeed())
			}()
			Expect(n.link.Pause(ctx, ws)).To(Succeed())
			<-done
			paused := n.status().State == upstream.StatePaused
			n.restart()
			Expect(n.status().State == upstream.StatePaused).To(Equal(paused))
		}
	})

	It("returns ErrNotLinked for a workspace the link does not sync", func() {
		Expect(n.link.Pause(ctx, "other")).To(MatchError(upstream.ErrNotLinked))
		Expect(n.link.Resume(ctx, "other")).To(MatchError(upstream.ErrNotLinked))
	})

	It("removes a paused workspace", func() {
		pause()
		Expect(n.link.RemoveWorkspace(ctx, ws, upstream.RemoveOptions{})).To(Succeed())
		_, ok := n.link.Status(ws)
		Expect(ok).To(BeFalse())
	})
})
