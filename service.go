package redis

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/cmskitdev/client"
	"github.com/cmskitdev/notion/types"
)

// ExportResult contains the results of an export operation.
type ExportResult struct {
	Start    time.Time                `json:"start"`
	End      time.Time                `json:"end"`
	Success  map[types.ObjectType]int `json:"success"`
	Requests int                      `json:"requests"`
	Errors   []ExportError            `json:"errors,omitempty"`
	mu       sync.RWMutex
}

// ExportError represents an error that occurred during export.
type ExportError struct {
	ObjectType types.ObjectType `json:"object_type"`
	ObjectID   string           `json:"object_id"`
	Error      string           `json:"error"`
	Timestamp  time.Time        `json:"timestamp"`
}

// NewExportResult creates a new ExportResult.
func NewExportResult() *ExportResult {
	return &ExportResult{
		Start:   time.Now(),
		Success: make(map[types.ObjectType]int),
		Errors:  []ExportError{},
	}
}

// Errored adds an error to the export result.
func (e *ExportResult) Errored(objectType types.ObjectType, objectID string, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.Errors = append(e.Errors, ExportError{
		ObjectType: objectType,
		ObjectID:   objectID,
		Error:      err.Error(),
		Timestamp:  time.Now(),
	})
}

// Service provides Redis export functionality demonstrating
// the new block-based comment functionality.
type Service struct {
	Plugin      *Plugin
	transformer *Transformer
	result      *ExportResult
}

// NewService creates a new Redis service instance.
func NewService(plugin *Plugin) (*Service, error) {
	return &Service{
		Plugin:      plugin,
		transformer: NewTransformer(plugin),
		result:      NewExportResult(),
	}, nil
}

// ExportBlocks demonstrates exporting blocks with their comments using the new BlockNamespace functionality.
func (s *Service) ExportBlocks(ctx context.Context, blockIDs []types.BlockID, includeComments bool) (*ExportResult, error) {
	s.result.Start = time.Now()
	defer func() {
		s.result.End = time.Now()
	}()

	opts := client.GetBlockOptions{
		IncludeComments: includeComments,
	}

	// Process each block with comments
	for _, blockID := range blockIDs {
		result := s.Plugin.NotionClient.Registry.Blocks().Get(ctx, blockID, opts)
		if result.IsError() {
			s.result.Errored(types.ObjectTypeBlock, blockID.String(), result.Error)
			continue
		}

		blockData := result.Data

		// Store the block
		if err := s.storeBlock(ctx, blockData.Block); err != nil {
			s.result.Errored(types.ObjectTypeBlock, blockID.String(), err)
			continue
		}
		s.result.Success[types.ObjectTypeBlock]++

		// Store comments if included
		if includeComments && len(blockData.Comments) > 0 {
			for _, comment := range blockData.Comments {
				if err := s.storeComment(ctx, comment); err != nil {
					s.result.Errored(types.ObjectTypeComment, comment.ID.String(), err)
					continue
				}
				s.result.Success[types.ObjectTypeComment]++
			}
		}
	}

	return s.result, nil
}

// ExportPageBlocks demonstrates exporting blocks from a page with comments.
func (s *Service) ExportPageBlocks(ctx context.Context, pageID types.PageID, includeComments, includeChildren bool) (*ExportResult, error) {
	s.result.Start = time.Now()
	defer func() {
		s.result.End = time.Now()
	}()

	// Get blocks from page with comment options
	opts := client.GetPageOptions{
		IncludeBlocks:   true,
		IncludeComments: includeComments,
		IncludeChildren: includeChildren,
	}

	pageResult := s.Plugin.NotionClient.Registry.Pages().Get(ctx, pageID, opts)
	if pageResult.IsError() {
		return s.result, pageResult.Error
	}

	pageData := pageResult.Data

	// Store the page
	if err := s.storePage(ctx, pageData.Page); err != nil {
		s.result.Errored(types.ObjectTypePage, pageID.String(), err)
	} else {
		s.result.Success[types.ObjectTypePage]++
	}

	// Store blocks (which now include comments when requested)
	for _, block := range pageData.Blocks {
		if err := s.storeBlock(ctx, block); err != nil {
			s.result.Errored(types.ObjectTypeBlock, block.ID.String(), err)
			continue
		}
		s.result.Success[types.ObjectTypeBlock]++
	}

	return s.result, nil
}

// Helper methods for storing objects in Redis
func (s *Service) storeBlock(ctx context.Context, block *types.Block) error {
	data, err := s.transformer.Transform(ctx, types.ObjectTypeBlock, block)
	if err != nil {
		return fmt.Errorf("failed to transform block: %w", err)
	}

	return s.Plugin.RedisClient.Request(StoreRequest{
		ObjectType: types.ObjectTypeBlock,
		Object:     data,
		TTL:        s.Plugin.Config.ClientConfig.TTL,
	})
}

func (s *Service) storePage(ctx context.Context, page *types.Page) error {
	data, err := s.transformer.Transform(ctx, types.ObjectTypePage, page)
	if err != nil {
		return fmt.Errorf("failed to transform page: %w", err)
	}

	return s.Plugin.RedisClient.Request(StoreRequest{
		ObjectType: types.ObjectTypePage,
		Object:     data,
		TTL:        s.Plugin.Config.ClientConfig.TTL,
	})
}

func (s *Service) storeComment(ctx context.Context, comment *types.Comment) error {
	data, err := s.transformer.Transform(ctx, types.ObjectTypeComment, comment)
	if err != nil {
		return fmt.Errorf("failed to transform comment: %w", err)
	}

	return s.Plugin.RedisClient.Request(StoreRequest{
		ObjectType: types.ObjectTypeComment,
		Object:     data,
		TTL:        s.Plugin.Config.ClientConfig.TTL,
	})
}
