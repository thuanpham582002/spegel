package containerd

import (
	"context"
	"errors"

	"github.com/opencontainers/go-digest"

	"github.com/spegel-org/spegel/pkg/oci"
	"github.com/spegel-org/spegel/pkg/store"
)

var (
	ErrMissingDigest = errors.New("image needs digest to be indexed")
)

type WalkFunc func(ctx context.Context, img oci.Image) ([]digest.Digest, error)

// Index tracks which image records reference which content digests. Containerd
// content is content-addressed and may be shared by many image names, so digest
// advertisements must only be withdrawn when the final indexed image reference
// disappears.
type Index struct {
	imageTagIdx     map[string]oci.Image
	imageContentIdx map[oci.Image]map[digest.Digest]struct{}
	contentRefCount map[digest.Digest]int
	walkFn          WalkFunc
}

func NewIndex(walkFn WalkFunc) *Index {
	return &Index{
		imageTagIdx:     map[string]oci.Image{},
		imageContentIdx: map[oci.Image]map[digest.Digest]struct{}{},
		contentRefCount: map[digest.Digest]int{},
		walkFn:          walkFn,
	}
}

func (idx *Index) Walk(ctx context.Context, img oci.Image) ([]store.Event, error) {
	if img.Digest == "" {
		return nil, ErrMissingDigest
	}

	// Exact duplicate notifications are common during pulls/imports. They must be
	// idempotent and must not increment content reference counts more than once.
	if _, ok := idx.imageContentIdx[img]; ok {
		return nil, nil
	}

	dgsts, err := idx.walkFn(ctx, img)
	if err != nil {
		return nil, err
	}

	events := make([]store.Event, 0, len(dgsts)+1)
	content := map[digest.Digest]struct{}{}
	for _, dgst := range dgsts {
		if dgst == "" {
			continue
		}
		if _, duplicate := content[dgst]; duplicate {
			continue
		}
		content[dgst] = struct{}{}
		idx.contentRefCount[dgst]++
		if idx.contentRefCount[dgst] == 1 {
			events = append(events, store.Event{Type: store.CreateEvent, Digest: dgst})
		}
	}
	idx.imageContentIdx[img] = content

	tagName, hasTag := img.TagName()
	if !hasTag {
		return events, nil
	}

	oldImg, tagAlreadyIndexed := idx.imageTagIdx[tagName]
	idx.imageTagIdx[tagName] = img
	if !tagAlreadyIndexed {
		// Tag routing is separate from digest routing. A tag event advertises the
		// tag key, while the content events above advertise digest keys.
		events = append(events, store.Event{
			Type:      store.CreateEvent,
			Reference: tagName,
			Digest:    img.Digest,
		})
		return events, nil
	}

	if oldImg == img {
		return events, nil
	}

	// The tag moved to a new immutable image. Keep the tag advertisement in
	// place, but release the content references held by the previous target.
	events = append(events, idx.removeImageContent(oldImg)...)
	delete(idx.imageContentIdx, oldImg)
	return events, nil
}

func (idx *Index) Remove(_ context.Context, img oci.Image) ([]store.Event, error) {
	tagName, hasTag := img.TagName()
	if img.Digest == "" {
		if !hasTag {
			return nil, ErrMissingDigest
		}
		indexed, ok := idx.imageTagIdx[tagName]
		if !ok {
			// Delete notifications may be replayed or may refer to an image that
			// was filtered during indexing. Treat them as an idempotent no-op.
			return nil, nil
		}
		img = indexed
	}

	events := []store.Event{}
	if hasTag {
		if indexed, ok := idx.imageTagIdx[tagName]; ok && indexed == img {
			delete(idx.imageTagIdx, tagName)
			events = append(events, store.Event{
				Type:      store.DeleteEvent,
				Reference: tagName,
				Digest:    img.Digest,
			})
		}
	}

	if _, ok := idx.imageContentIdx[img]; !ok {
		return events, nil
	}
	events = append(events, idx.removeImageContent(img)...)
	delete(idx.imageContentIdx, img)
	return events, nil
}

func (idx *Index) removeImageContent(img oci.Image) []store.Event {
	events := []store.Event{}
	for dgst := range idx.imageContentIdx[img] {
		count := idx.contentRefCount[dgst]
		if count <= 1 {
			delete(idx.contentRefCount, dgst)
			events = append(events, store.Event{Type: store.DeleteEvent, Digest: dgst})
			continue
		}
		idx.contentRefCount[dgst] = count - 1
	}
	return events
}
