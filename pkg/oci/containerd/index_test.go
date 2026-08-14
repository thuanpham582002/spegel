package containerd

import (
	"context"
	"testing"

	"github.com/go-openapi/testify/v2/require"
	"github.com/opencontainers/go-digest"

	"github.com/spegel-org/spegel/pkg/oci"
	"github.com/spegel-org/spegel/pkg/store"
)

func TestIndexRejectsImageWithoutDigest(t *testing.T) {
	t.Parallel()

	idx := NewIndex(func(context.Context, oci.Image) ([]digest.Digest, error) { return nil, nil })
	img := testImage("docker.io", "library/ubuntu", "latest", "")

	events, err := idx.Walk(t.Context(), img)
	require.ErrorIs(t, err, ErrMissingDigest)
	require.Nil(t, events)
}

func TestIndexTagUpdateMaintainsContentRefCounts(t *testing.T) {
	t.Parallel()

	shared := digest.FromString("shared")
	v1Root := digest.FromString("v1-root")
	v1Only := digest.FromString("v1-only")
	v2Root := digest.FromString("v2-root")
	v2Only := digest.FromString("v2-only")

	v1 := testImage("docker.io", "foo/bar", "latest", v1Root)
	v2 := testImage("docker.io", "foo/bar", "latest", v2Root)
	walks := map[oci.Image][]digest.Digest{
		v1: {v1Root, shared, v1Only},
		v2: {v2Root, shared, v2Only},
	}
	idx := NewIndex(func(_ context.Context, img oci.Image) ([]digest.Digest, error) {
		return walks[img], nil
	})

	events, err := idx.Walk(t.Context(), v1)
	require.NoError(t, err)
	require.Equal(t, map[string]int{
		"CREATE:" + v1Root.String():       1,
		"CREATE:" + shared.String():       1,
		"CREATE:" + v1Only.String():       1,
		"CREATE:docker.io/foo/bar:latest": 1,
	}, eventCounts(events))
	require.EqualT(t, 1, idx.contentRefCount[shared])

	// Replayed create/update events must be idempotent.
	events, err = idx.Walk(t.Context(), v1)
	require.NoError(t, err)
	require.Empty(t, events)
	require.EqualT(t, 1, idx.contentRefCount[shared])

	// Updating the tag keeps the tag route and shared digest route while swapping
	// only content that became newly reachable/unreachable.
	events, err = idx.Walk(t.Context(), v2)
	require.NoError(t, err)
	require.Equal(t, map[string]int{
		"CREATE:" + v2Root.String(): 1,
		"CREATE:" + v2Only.String(): 1,
		"DELETE:" + v1Root.String(): 1,
		"DELETE:" + v1Only.String(): 1,
	}, eventCounts(events))
	require.Equal(t, v2, idx.imageTagIdx["docker.io/foo/bar:latest"])
	require.Len(t, idx.imageContentIdx, 1)
	require.EqualT(t, 1, idx.contentRefCount[shared])

	// Containerd ImageDelete events for tagged images do not carry the target
	// digest. Remove must resolve that target from the in-memory tag index.
	tagOnly := testImage("docker.io", "foo/bar", "latest", "")
	events, err = idx.Remove(t.Context(), tagOnly)
	require.NoError(t, err)
	require.Equal(t, map[string]int{
		"DELETE:docker.io/foo/bar:latest": 1,
		"DELETE:" + v2Root.String():       1,
		"DELETE:" + shared.String():       1,
		"DELETE:" + v2Only.String():       1,
	}, eventCounts(events))
	require.Empty(t, idx.imageTagIdx)
	require.Empty(t, idx.imageContentIdx)
	require.Empty(t, idx.contentRefCount)

	// Replayed delete events are no-ops.
	events, err = idx.Remove(t.Context(), tagOnly)
	require.NoError(t, err)
	require.Empty(t, events)
}

func TestIndexSharedContentAcrossAliases(t *testing.T) {
	t.Parallel()

	root := digest.FromString("root")
	layer := digest.FromString("layer")
	a := testImage("example.invalid", "demo/image", "a", root)
	b := testImage("example.invalid", "demo/image", "b", root)
	walks := map[oci.Image][]digest.Digest{
		a: {root, layer},
		b: {root, layer},
	}
	idx := NewIndex(func(_ context.Context, img oci.Image) ([]digest.Digest, error) {
		return walks[img], nil
	})

	events, err := idx.Walk(t.Context(), a)
	require.NoError(t, err)
	require.EqualT(t, 3, len(events)) // two digests + tag a

	events, err = idx.Walk(t.Context(), b)
	require.NoError(t, err)
	require.Equal(t, map[string]int{"CREATE:example.invalid/demo/image:b": 1}, eventCounts(events))
	require.EqualT(t, 2, idx.contentRefCount[root])
	require.EqualT(t, 2, idx.contentRefCount[layer])

	events, err = idx.Remove(t.Context(), a)
	require.NoError(t, err)
	require.Equal(t, map[string]int{"DELETE:example.invalid/demo/image:a": 1}, eventCounts(events))
	require.EqualT(t, 1, idx.contentRefCount[root])
	require.EqualT(t, 1, idx.contentRefCount[layer])

	events, err = idx.Remove(t.Context(), b)
	require.NoError(t, err)
	require.Equal(t, map[string]int{
		"DELETE:example.invalid/demo/image:b": 1,
		"DELETE:" + root.String():             1,
		"DELETE:" + layer.String():            1,
	}, eventCounts(events))
	require.Empty(t, idx.contentRefCount)
}

func testImage(registry, repository, tag string, dgst digest.Digest) oci.Image {
	return oci.Image{Reference: oci.Reference{
		Registry: registry, Repository: repository, Tag: tag, Digest: dgst,
	}}
}

func eventCounts(events []store.Event) map[string]int {
	counts := map[string]int{}
	for _, event := range events {
		counts[string(event.Type)+":"+event.Key()]++
	}
	return counts
}
