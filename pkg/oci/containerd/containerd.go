package containerd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"time"

	eventtypes "github.com/containerd/containerd/api/events"
	"github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/core/events"
	"github.com/containerd/containerd/v2/core/images"
	"github.com/containerd/containerd/v2/plugins"
	"github.com/containerd/errdefs"
	"github.com/containerd/typeurl/v2"
	"github.com/go-logr/logr"
	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"google.golang.org/grpc"

	"github.com/spegel-org/spegel/internal/option"
	"github.com/spegel-org/spegel/internal/resilient"
	"github.com/spegel-org/spegel/pkg/httpx"
	"github.com/spegel-org/spegel/pkg/oci"
	"github.com/spegel-org/spegel/pkg/store"
)

const (
	listImageFilter = `name~="^.+/"`
)

type ContainerdConfig struct {
	Conn         net.Conn
	ContentPath  string
	ImageFilters []oci.Filter
}

type ContainerdOption = option.Option[ContainerdConfig]

func WithContentPath(path string) ContainerdOption {
	return func(c *ContainerdConfig) error {
		c.ContentPath = path
		return nil
	}
}

func WithConnection(conn net.Conn) ContainerdOption {
	return func(c *ContainerdConfig) error {
		c.Conn = conn
		return nil
	}
}

func WithImageFilters(filters []oci.Filter) ContainerdOption {
	return func(c *ContainerdConfig) error {
		c.ImageFilters = slices.Clone(filters)
		return nil
	}
}

var _ store.Store = &Containerd{}

type Containerd struct {
	client       *client.Client
	mediaTypeIdx *lru.Cache[digest.Digest, string]
	contentPath  string
	imageFilters []oci.Filter
}

func NewContainerd(ctx context.Context, socketPath, namespace string, opts ...ContainerdOption) (*Containerd, error) {
	cfg := ContainerdConfig{}
	err := option.Apply(&cfg, opts...)
	if err != nil {
		return nil, err
	}

	clientOpts := []client.Opt{
		client.WithDefaultNamespace(namespace),
	}
	if cfg.Conn != nil {
		dialOpt := grpc.WithContextDialer(func(ctx context.Context, s string) (net.Conn, error) {
			return cfg.Conn, nil
		})
		clientOpts = append(clientOpts, client.WithExtraDialOpts([]grpc.DialOption{dialOpt}))
	}
	client, err := client.New(socketPath, clientOpts...)
	if err != nil {
		return nil, err
	}

	contentPath := cfg.ContentPath
	if contentPath == "" {
		contentPath, err = getContentPath(ctx, client)
		if err != nil {
			return nil, err
		}
	}

	mediaTypeIdx, err := lru.New[digest.Digest, string](100)
	if err != nil {
		return nil, err
	}

	c := &Containerd{
		client:       client,
		mediaTypeIdx: mediaTypeIdx,
		contentPath:  contentPath,
		imageFilters: slices.Clone(cfg.ImageFilters),
	}
	return c, nil
}

func (c *Containerd) Client() *client.Client {
	return c.client
}

func (c *Containerd) Close() error {
	err := c.client.Close()
	if err != nil {
		return err
	}
	return nil
}

func (c *Containerd) ListImages(ctx context.Context) ([]oci.Image, error) {
	cImgs, err := c.client.ImageService().List(ctx, listImageFilter)
	if err != nil {
		return nil, err
	}
	tagDgsts := map[digest.Digest]string{}
	imgs := []oci.Image{}
	for _, cImg := range cImgs {
		img, err := oci.ParseImage(cImg.Name, oci.WithDigest(cImg.Target.Digest))
		if err != nil {
			logr.FromContextOrDiscard(ctx).Error(err, "skipping image that cannot be parsed", "image", cImg.Name)
			continue
		}
		if img.Tag != "" {
			tagDgsts[img.Digest] = img.Tag
		}
		imgs = append(imgs, img)
	}
	// Remove duplicate digest images that already have tags.
	imgs = slices.DeleteFunc(imgs, func(img oci.Image) bool {
		if img.Tag != "" {
			return false
		}
		if _, ok := tagDgsts[img.Digest]; ok {
			return true
		}
		return false
	})
	return imgs, nil
}

func (c *Containerd) Name() string {
	return "containerd"
}

func (c *Containerd) Resolve(ctx context.Context, ref string) (digest.Digest, error) {
	cImg, err := c.client.ImageService().Get(ctx, ref)
	if errors.Is(err, errdefs.ErrNotFound) {
		return "", errors.Join(store.ErrNotFound, err)
	}
	if err != nil {
		return "", err
	}
	return cImg.Target.Digest, nil
}

func (c *Containerd) Descriptor(ctx context.Context, dgst digest.Digest) (store.Descriptor, error) {
	info, err := c.client.ContentStore().Info(ctx, dgst)
	if errors.Is(err, errdefs.ErrNotFound) {
		return store.Descriptor{}, errors.Join(store.ErrNotFound, err)
	}
	if err != nil {
		return store.Descriptor{}, err
	}

	mt, ok := c.mediaTypeIdx.Get(dgst)
	if !ok {
		mt, err = func() (string, error) {
			if info.Size > oci.ManifestMaxSize {
				return httpx.ContentTypeBinary, nil
			}
			rc, err := c.Open(ctx, dgst)
			if err != nil {
				return "", err
			}
			defer rc.Close()
			mt, err := oci.FingerprintMediaType(rc)
			if err != nil {
				return "", err
			}
			return mt, nil
		}()
		if err != nil {
			return store.Descriptor{}, err
		}
		c.mediaTypeIdx.Add(dgst, mt)
	}

	desc := store.Descriptor{
		Size:      info.Size,
		Digest:    dgst,
		MediaType: mt,
	}
	return desc, nil
}

func (c *Containerd) Open(ctx context.Context, dgst digest.Digest) (io.ReadSeekCloser, error) {
	if c.contentPath != "" {
		path := filepath.Join(c.contentPath, "blobs", dgst.Algorithm().String(), dgst.Encoded())
		file, err := os.Open(path)
		if errors.Is(err, os.ErrNotExist) {
			return nil, errors.Join(store.ErrNotFound, err)
		}
		if err != nil {
			return nil, err
		}
		return file, nil
	}
	ra, err := c.client.ContentStore().ReaderAt(ctx, ocispec.Descriptor{Digest: dgst})
	if errors.Is(err, errdefs.ErrNotFound) {
		return nil, errors.Join(store.ErrNotFound, err)
	}
	if err != nil {
		return nil, err
	}
	return struct {
		io.ReadSeeker
		io.Closer
	}{
		ReadSeeker: io.NewSectionReader(ra, 0, ra.Size()),
		Closer:     ra,
	}, nil
}

func (c *Containerd) Subscribe(ctx context.Context) ([]string, <-chan store.Event, error) {
	log := logr.FromContextOrDiscard(ctx)

	subCtx, subCancel := context.WithCancel(ctx)
	eventCh := make(chan store.Event)
	eventFilters := []string{`topic~="/images/create|/images/update|/images/delete",event.name~="^.+/"`}
	envelopeCh, cErrCh := c.client.EventService().Subscribe(subCtx, eventFilters...)

	// Resolve an image record by the name containerd actually stores. A tagged
	// image enriched with its target digest must still be looked up by tag; raw
	// `ctr images import` does not create a digest-only image name.
	imageStoreName := func(img oci.Image) string {
		if tagName, ok := img.TagName(); ok {
			return tagName
		}
		return img.String()
	}

	// Walk the immutable image graph and return every content digest that Spegel
	// may serve. The root manifest is included explicitly because images.Walk's
	// handler reports children, not the descriptor currently being handled.
	walkFn := func(ctx context.Context, img oci.Image) ([]digest.Digest, error) {
		name := imageStoreName(img)
		cImg, err := c.client.ImageService().Get(ctx, name)
		if errors.Is(err, errdefs.ErrNotFound) {
			return nil, errors.Join(store.ErrNotFound, err)
		}
		if err != nil {
			return nil, err
		}
		if cImg.Target.Digest != img.Digest {
			return nil, fmt.Errorf("image %q target changed from %s to %s", name, img.Digest, cImg.Target.Digest)
		}
		seen := map[digest.Digest]struct{}{img.Digest: {}}
		dgsts := []digest.Digest{img.Digest}
		if _, err := c.client.ContentStore().Info(ctx, img.Digest); err != nil {
			if errors.Is(err, errdefs.ErrNotFound) {
				return nil, errors.Join(store.ErrNotFound, err)
			}
			return nil, err
		}
		handler := images.HandlerFunc(func(ctx context.Context, desc ocispec.Descriptor) ([]ocispec.Descriptor, error) {
			children, err := images.ChildrenHandler(c.client.ContentStore()).Handle(ctx, desc)
			if errors.Is(err, errdefs.ErrNotFound) {
				return nil, errors.Join(store.ErrNotFound, err)
			}
			if err != nil {
				return nil, err
			}
			for _, child := range children {
				if _, ok := seen[child.Digest]; ok {
					continue
				}
				seen[child.Digest] = struct{}{}
				dgsts = append(dgsts, child.Digest)
			}
			return children, nil
		})
		err = images.Walk(ctx, handler, cImg.Target)
		if err != nil {
			return nil, err
		}
		return dgsts, nil
	}
	idx := NewIndex(walkFn)
	imgs, err := c.ListImages(ctx)
	if err != nil {
		subCancel()
		return nil, nil, err
	}
	initial := []string{}
	for _, img := range imgs {
		if oci.MatchesFilter(img.Reference, c.imageFilters) {
			continue
		}
		events, walkErr := idx.Walk(ctx, img)
		if walkErr != nil {
			// One malformed or partially-garbage-collected image must not make the
			// whole node registry unavailable. Do not advertise that image.
			log.Error(walkErr, "skipping image that cannot be indexed", "image", img.String())
			continue
		}
		for _, event := range events {
			if key := event.Key(); key != "" {
				initial = append(initial, key)
			}
		}
	}

	// Handle new events.
	go func() {
		defer close(eventCh)
		for {
			select {
			case <-subCtx.Done():
				return
			case envelope, ok := <-envelopeCh:
				if !ok {
					return
				}
				events, err := c.handleEvent(subCtx, *envelope, idx)
				if err != nil {
					log.Error(err, "error when handling containerd event")
					continue
				}
				for _, event := range events {
					eventCh <- event
				}
			}
		}
	}()

	go func() {
		// Required so that the event channel closes in case containerd is restarted.
		defer subCancel()
		for err := range cErrCh {
			if errors.Is(err, context.Canceled) {
				return
			}
			log.Error(err, "received containerd event error")
		}
	}()

	return initial, eventCh, nil
}

func (c *Containerd) handleEvent(ctx context.Context, envelope events.Envelope, idx *Index) ([]store.Event, error) {
	if envelope.Event == nil {
		return nil, errors.New("envelope event cannot be nil")
	}
	evt, err := typeurl.UnmarshalAny(envelope.Event)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal envelope event: %w", err)
	}
	switch e := evt.(type) {
	case *eventtypes.ImageCreate:
		return c.indexImageEvent(ctx, e.GetName(), idx)
	case *eventtypes.ImageUpdate:
		return c.indexImageEvent(ctx, e.GetName(), idx)
	case *eventtypes.ImageDelete:
		img, err := oci.ParseImage(e.GetName(), oci.AllowTagOnly())
		if err != nil {
			return nil, err
		}
		// ImageDelete is emitted after the image metadata record is removed, so
		// digest enrichment must come from the in-memory index, not ImageService.Get.
		return idx.Remove(ctx, img)
	default:
		return nil, fmt.Errorf("unsupported event type %T", evt)
	}
}

func (c *Containerd) indexImageEvent(ctx context.Context, name string, idx *Index) ([]store.Event, error) {
	img, err := oci.ParseImage(name, oci.AllowTagOnly())
	if err != nil {
		return nil, err
	}
	if oci.MatchesFilter(img.Reference, c.imageFilters) {
		return nil, nil
	}
	return resilient.RetryValue(
		ctx,
		10,
		resilient.BackoffDelay(10*time.Millisecond, 250*time.Millisecond),
		func(ctx context.Context) ([]store.Event, error) {
			resolved := img
			if resolved.Digest == "" {
				cImg, err := c.client.ImageService().Get(ctx, name)
				if errors.Is(err, errdefs.ErrNotFound) {
					return nil, errors.Join(store.ErrNotFound, err)
				}
				if err != nil {
					return nil, resilient.Unrecoverable(err)
				}
				resolved.Digest = cImg.Target.Digest
			}
			events, err := idx.Walk(ctx, resolved)
			if err != nil && !errors.Is(err, store.ErrNotFound) {
				return nil, resilient.Unrecoverable(err)
			}
			return events, err
		},
		resilient.WithLastErrorOnly(),
	)
}

func getContentPath(ctx context.Context, client *client.Client) (string, error) {
	pluginInfo, err := client.IntrospectionService().PluginInfo(ctx, string(plugins.ContentPlugin), "content", nil)
	if err != nil {
		return "", err
	}
	root, ok := pluginInfo.Plugin.Exports["root"]
	if !ok {
		logr.FromContextOrDiscard(ctx).Info("falling back to reading content from socket as content path could not be found in plugin")
		return "", nil
	}
	ok, err = dirExists(root)
	if err != nil && !errors.Is(err, os.ErrPermission) {
		return "", err
	}
	if !ok {
		logr.FromContextOrDiscard(ctx).Info("falling back to reading content from socket as content path directory does not exist")
		return "", nil
	}
	return root, nil
}
