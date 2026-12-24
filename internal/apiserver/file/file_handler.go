/*
Copyright 2026 The llm-d Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// The file provides HTTP handlers for file-related API endpoints.
// It implements the OpenAI compatible Files API endpoints for uploading, downloading, listing, and deleting files.
package file

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/llm-d/llm-d-batch-gateway/internal/apiserver/common"
	dbapi "github.com/llm-d/llm-d-batch-gateway/internal/database/api"
	fsapi "github.com/llm-d/llm-d-batch-gateway/internal/files_store/api"
	fsio "github.com/llm-d/llm-d-batch-gateway/internal/files_store/io"
	"github.com/llm-d/llm-d-batch-gateway/internal/shared/converter"
	"github.com/llm-d/llm-d-batch-gateway/internal/shared/openai"
	"github.com/llm-d/llm-d-batch-gateway/internal/util/clientset"
	ucom "github.com/llm-d/llm-d-batch-gateway/internal/util/com"
	"github.com/llm-d/llm-d-batch-gateway/internal/util/logging"
	uotel "github.com/llm-d/llm-d-batch-gateway/internal/util/otel"
)

const (
	defaultListFilesLimit = 20
	maxListFilesLimit     = 10000
	maxUploadFormOverhead = 1 << 20
	maxUploadFileSize     = math.MaxInt64 - maxUploadFormOverhead
	// maxMultipartParts is the most parts one upload request may have. It keeps
	// the limit Go's multipart ReadForm applied before uploads were streamed.
	maxMultipartParts = 1000
)

// Compile-time check: FileAPIHandler implements common.ApiHandler.
var _ common.ApiHandler = (*FileAPIHandler)(nil)

type FileAPIHandler struct {
	config  *common.ServerConfig
	clients *clientset.Clientset
}

type stagedStreamOpener interface {
	OpenStagedStream(ctx context.Context, fileName, folderName string, fileSizeLimit, lineNumLimit int64) (fsapi.StreamWriter, error)
}

func NewFileAPIHandler(config *common.ServerConfig, clients *clientset.Clientset) *FileAPIHandler {
	return &FileAPIHandler{
		config:  config,
		clients: clients,
	}
}

func (c *FileAPIHandler) GetRoutes() []common.Route {
	return []common.Route{
		{
			Method:      http.MethodPost,
			Pattern:     "/v1/files",
			HandlerFunc: c.CreateFile,
			SpanName:    "api-create-file",
		},
		{
			Method:      http.MethodGet,
			Pattern:     "/v1/files",
			HandlerFunc: c.ListFiles,
			SpanName:    "api-list-file",
		},
		{
			Method:      http.MethodGet,
			Pattern:     "/v1/files/{file_id}",
			HandlerFunc: c.RetrieveFile,
			SpanName:    "api-get-file",
		},
		{
			Method:      http.MethodGet,
			Pattern:     "/v1/files/{file_id}/content",
			HandlerFunc: c.DownloadFile,
			SpanName:    "api-download-file",
		},
		{
			Method:      http.MethodDelete,
			Pattern:     "/v1/files/{file_id}",
			HandlerFunc: c.DeleteFile,
			SpanName:    "api-delete-file",
		},
	}
}

// getFileItemFromDB retrieves a file item by ID.
// Returns the file item if found, or an API error.
func (c *FileAPIHandler) getFileItemFromDB(r *http.Request, operation string) (*dbapi.FileItem, *openai.APIError) {
	ctx := r.Context()
	logger := logging.FromRequest(r)

	fileID := r.PathValue(common.PathParamFileID)
	if fileID == "" {
		apiErr := openai.NewAPIError(
			http.StatusBadRequest,
			"",
			"file_id is required",
			nil,
		)
		return nil, &apiErr
	}

	logger.V(logging.DEBUG).Info(operation + " file request")

	// Get tenant ID from context
	tenantID := common.GetTenantIDFromContext(ctx)

	// Retrieve file metadata from database
	query := &dbapi.FileQuery{
		BaseQuery: dbapi.BaseQuery{
			IDs:      []string{fileID},
			TenantID: tenantID,
		},
	}
	items, _, _, err := c.clients.FileDB.DBGet(ctx, query, true, 0, 1)
	if err != nil {
		logger.Error(err, "failed to retrieve file metadata")
		apiErr := openai.NewAPIError(http.StatusInternalServerError, "", "Internal Server Error", nil)
		return nil, &apiErr
	}

	if len(items) == 0 {
		logger.Info("file not found")
		apiErr := openai.NewAPIError(
			http.StatusNotFound,
			"",
			fmt.Sprintf("File with ID %s not found", fileID),
			nil,
		)
		return nil, &apiErr
	}

	item := items[0]

	// Validate tenant isolation if tenant ID is present in request
	if item.TenantID != tenantID {
		logger.Info("file not found - tenant mismatch", "request_tenant", tenantID, "file_tenant", item.TenantID)
		apiErr := openai.NewAPIError(
			http.StatusNotFound,
			"",
			fmt.Sprintf("File with ID %s not found", fileID),
			nil,
		)
		return nil, &apiErr
	}

	return item, nil
}

func (c *FileAPIHandler) CreateFile(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	logger := logging.FromRequest(r)

	// Input file must be formatted as a JSONL file, and must be uploaded with the purpose batch.
	// The file can contain up to 50,000 requests, and can be up to 200 MB in size.

	// Bound the whole request while allowing multipart framing and metadata.
	maxFileSize := c.config.FileAPI.GetMaxSizeBytes()
	maxRequestSize := int64(math.MaxInt64)
	if maxFileSize <= maxUploadFileSize {
		maxRequestSize = maxFileSize + maxUploadFormOverhead
	}
	writeSizeError := func() {
		logger.V(logging.DEBUG).Info("file upload request exceeds size limit",
			"contentLength", r.ContentLength, "limit", maxRequestSize)
		common.WriteAPIError(w, r, openai.NewAPIError(
			http.StatusBadRequest, "",
			fmt.Sprintf("File size exceeds the maximum allowed size of %d bytes or multipart overhead exceeds %d bytes", maxFileSize, maxUploadFormOverhead), nil,
		))
	}
	writeStoreError := func(storeErr error) {
		var sizeErr *http.MaxBytesError
		switch {
		case errors.As(storeErr, &sizeErr):
			writeSizeError()
		case errors.Is(storeErr, fsapi.ErrFileTooLarge):
			logger.V(logging.DEBUG).Info("file size exceeds limit during upload", "limit", maxFileSize)
			apiErr := openai.NewAPIError(
				http.StatusBadRequest,
				"",
				fmt.Sprintf("File size exceeds the maximum allowed size of %d bytes", maxFileSize),
				nil,
			)
			common.WriteAPIError(w, r, apiErr)
		case errors.Is(storeErr, fsapi.ErrTooManyLines):
			maxLines := c.config.FileAPI.GetMaxLineCount()
			logger.V(logging.DEBUG).Info("file line count exceeds limit during upload", "limit", maxLines)
			apiErr := openai.NewAPIError(
				http.StatusBadRequest,
				"",
				fmt.Sprintf("File exceeds the maximum allowed line count of %d", maxLines),
				nil,
			)
			common.WriteAPIError(w, r, apiErr)
		case errors.Is(storeErr, fsapi.ErrFileExists):
			logger.V(logging.DEBUG).Info("file already exists in storage")
			apiErr := openai.NewAPIError(
				http.StatusConflict,
				"",
				"A file with this name already exists",
				nil,
			)
			common.WriteAPIError(w, r, apiErr)
		default:
			logger.Error(storeErr, "failed to store file content")
			common.WriteInternalServerError(w, r)
		}
	}
	if r.ContentLength > maxRequestSize {
		writeSizeError()
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestSize)
	multipartReader, err := r.MultipartReader()
	if err != nil {
		logger.Error(err, "failed to read multipart upload")
		common.WriteAPIError(w, r, openai.NewAPIError(
			http.StatusBadRequest,
			"",
			"Invalid multipart/form-data request",
			nil,
		))
		return
	}

	// Get tenant ID from context to use as folder name.
	tenantID := common.GetTenantIDFromContext(ctx)
	folderName, err := ucom.GetFolderNameByTenantID(tenantID)
	if err != nil {
		logger.Error(err, "failed to get folder name from tenant ID", "tenantID", tenantID)
		common.WriteInternalServerError(w, r)
		return
	}

	formValues := make(map[string]string, 3)
	var partCount int
	var fileID, origName, storageName string
	var fileMeta *fsapi.BatchFileMetadata
	var uploadReader *fsio.LimitedCountingReader
	var fileWriter fsapi.StreamWriter
	var parseErr, storeErr error
	var fileWriterOpen, fileWriterDone, stored, success bool
	defer func() {
		if fileWriterOpen && !fileWriterDone {
			fileWriterDone = true
			if err := fileWriter.Abort(ctx); err != nil {
				logger.Error(err, "failed to abort file upload", "storageName", storageName, "folderName", folderName)
			}
		}
		if stored && !success {
			if err := c.clients.File.Delete(ctx, storageName, folderName); err != nil {
				logger.Error(err, "failed to cleanup file", "storageName", storageName, "folderName", folderName)
			}
		}
	}()

multipartParts:
	for {
		part, err := multipartReader.NextPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			parseErr = err
			break
		}
		partCount++
		if partCount > maxMultipartParts {
			logger.V(logging.DEBUG).Info("file upload request exceeds part limit", "limit", maxMultipartParts)
			common.WriteAPIError(w, r, openai.NewAPIError(
				http.StatusBadRequest,
				"",
				fmt.Sprintf("Too many multipart/form-data parts: maximum is %d", maxMultipartParts),
				nil,
			))
			return
		}

		name := part.FormName()
		if name == "file" && part.FileName() != "" && fileMeta == nil {
			fileID = ucom.NewFileID()
			trace.SpanFromContext(ctx).SetAttributes(attribute.String(uotel.AttrInputFileID, fileID))
			origName = filepath.Base(part.FileName())
			if origName == "" || origName == "." || origName == ".." || origName == "/" {
				origName = fileID + ".jsonl"
			}
			storageName = ucom.FileStorageName(fileID, origName)
			stagedOpener, hasStagedOpener := c.clients.File.(stagedStreamOpener)
			if hasStagedOpener {
				fileWriter, storeErr = stagedOpener.OpenStagedStream(ctx, storageName, folderName, maxFileSize, c.config.FileAPI.GetMaxLineCount())
			} else {
				fileWriter, storeErr = c.clients.File.OpenStream(ctx, storageName, folderName)
			}
			if storeErr != nil {
				break
			}
			fileWriterOpen = true
			uploadReader = &fsio.LimitedCountingReader{
				Reader:    part,
				SizeLimit: maxFileSize,
				LineLimit: c.config.FileAPI.GetMaxLineCount(),
			}
			_, storeErr = io.Copy(fileWriter, uploadReader)
			if storeErr != nil {
				break
			}
			fileMeta = &fsapi.BatchFileMetadata{Size: uploadReader.BytesRead, LinesNumber: uploadReader.LineCount}
			if err := part.Close(); err != nil {
				parseErr = err
				break
			}
			continue
		}

		switch name {
		case "purpose", "expires_after[anchor]", "expires_after[seconds]":
			if _, exists := formValues[name]; exists {
				continue
			}
			value, err := io.ReadAll(io.LimitReader(part, maxUploadFormOverhead+1))
			if err != nil {
				parseErr = err
				break multipartParts
			}
			if len(value) > maxUploadFormOverhead {
				writeSizeError()
				return
			}
			formValues[name] = string(value)
		}
	}

	if storeErr != nil {
		writeStoreError(storeErr)
		return
	}

	if parseErr != nil {
		var sizeErr *http.MaxBytesError
		if errors.As(parseErr, &sizeErr) {
			writeSizeError()
			return
		}
		logger.Error(parseErr, "failed to read multipart upload")
		common.WriteInternalServerError(w, r)
		return
	}
	if fileMeta == nil {
		common.WriteAPIError(w, r, openai.NewAPIError(
			http.StatusBadRequest,
			"",
			"Missing required parameter: 'file'",
			nil,
		))
		return
	}

	formValue := func(name string) string {
		if values, ok := r.URL.Query()[name]; ok && len(values) > 0 {
			return values[0]
		}
		return formValues[name]
	}

	// Parse purpose parameter
	purposeStr := formValue("purpose")
	if purposeStr == "" {
		logger.V(logging.DEBUG).Info("missing required parameter: purpose")
		apiErr := openai.NewAPIError(
			http.StatusBadRequest,
			"",
			"Missing required parameter: 'purpose'",
			nil,
		)
		common.WriteAPIError(w, r, apiErr)
		return
	}
	purpose := openai.FileObjectPurpose(purposeStr)
	if !purpose.IsValid() {
		logger.Info("invalid file purpose", "purpose", purpose)
		apiErr := openai.NewAPIError(
			http.StatusBadRequest,
			"",
			fmt.Sprintf("Invalid file purpose '%s'. Must be one of: assistants, assistants_output, batch, batch_output, fine-tune, fine-tune-results, vision, user_data", purpose),
			nil,
		)
		common.WriteAPIError(w, r, apiErr)
		return
	}

	// Parse expires_after parameters
	// By default, files with purpose=batch expire after 30 days.
	createdAt := time.Now().UTC().Unix()
	var expiresAt int64
	expiresAfterAnchor := formValue("expires_after[anchor]")
	expiresAfterSecondsStr := formValue("expires_after[seconds]")
	if expiresAfterAnchor != "" || expiresAfterSecondsStr != "" {
		// validate that both anchor and seconds are provided
		if expiresAfterAnchor == "" || expiresAfterSecondsStr == "" {
			logger.V(logging.DEBUG).Info("incomplete expires_after parameters", "anchor", expiresAfterAnchor, "seconds", expiresAfterSecondsStr)
			apiErr := openai.NewAPIError(
				http.StatusBadRequest,
				"",
				"both expires_after[anchor] and expires_after[seconds] must be provided together",
				nil,
			)
			common.WriteAPIError(w, r, apiErr)
			return
		}

		// validate anchor value - only "created_at" is supported
		if expiresAfterAnchor != "created_at" {
			logger.V(logging.DEBUG).Info("invalid expires_after anchor", "anchor", expiresAfterAnchor)
			apiErr := openai.NewAPIError(
				http.StatusBadRequest,
				"",
				fmt.Sprintf("invalid expires_after[anchor] '%s'. Only 'created_at' is supported", expiresAfterAnchor),
				nil,
			)
			common.WriteAPIError(w, r, apiErr)
			return
		}

		expiresAfterSeconds, err := strconv.ParseInt(expiresAfterSecondsStr, 10, 64)
		if err != nil {
			logger.V(logging.DEBUG).Info("invalid expires_after seconds", "seconds", expiresAfterSecondsStr, "error", err)
			apiErr := openai.NewAPIError(
				http.StatusBadRequest,
				"",
				"invalid expires_after[seconds]: must be a valid integer",
				nil,
			)
			common.WriteAPIError(w, r, apiErr)
			return
		}

		if expiresAfterSeconds < openai.MinExpirationSeconds || expiresAfterSeconds > openai.MaxExpirationSeconds {
			logger.V(logging.DEBUG).Info("expires_after seconds out of range", "seconds", expiresAfterSeconds)
			apiErr := openai.NewAPIError(
				http.StatusBadRequest,
				"",
				fmt.Sprintf("expires_after[seconds] must be between %d (1 hour) and %d (30 days)", openai.MinExpirationSeconds, openai.MaxExpirationSeconds),
				nil,
			)
			common.WriteAPIError(w, r, apiErr)
			return
		}

		expiresAt = createdAt + expiresAfterSeconds

		logger.V(logging.DEBUG).Info("file expiration set from request", "anchor", expiresAfterAnchor, "seconds", expiresAfterSeconds, "expiresAt", expiresAt)
	} else {
		// Use default expire seconds from config if expires_after not provided
		expiresAfterSeconds := c.config.FileAPI.GetDefaultExpirationSeconds()
		expiresAt = createdAt + expiresAfterSeconds
		logger.V(logging.DEBUG).Info("file expiration set from config default", "seconds", expiresAfterSeconds, "expiresAt", expiresAt)
	}

	fileWriterDone = true
	committedMeta, commitErr := fileWriter.Commit(ctx)
	if commitErr != nil {
		writeStoreError(commitErr)
		return
	}
	if committedMeta != nil {
		fileMeta = committedMeta
	}
	if uploadReader != nil && fileMeta != nil {
		fileMeta.LinesNumber = uploadReader.LineCount
	}
	stored = true

	logger.V(logging.DEBUG).Info("file content stored successfully", "file_id", fileID, "size", fileMeta.Size)

	// Construct the FileObject domain object
	var expiresAtPtr *int64
	if expiresAt > 0 {
		expiresAtPtr = &expiresAt
	}
	fileObj := openai.FileObject{
		ID:        fileID,
		Bytes:     fileMeta.Size,
		CreatedAt: createdAt,
		ExpiresAt: expiresAtPtr,
		Filename:  origName,
		Object:    "file",
		Purpose:   purpose,
		Status:    openai.FileObjectStatusUploaded,
	}

	// Save file metadata to database
	dbItem, err := converter.FileToDBItem(&fileObj, tenantID, dbapi.Tags{})
	if err != nil {
		logger.Error(err, "failed to convert file to database item", "file_id", fileID)
		common.WriteInternalServerError(w, r)
		return
	}
	if err := c.clients.FileDB.DBStore(ctx, dbItem); err != nil {
		logger.Error(err, "failed to store file metadata", "file_id", fileID)
		common.WriteInternalServerError(w, r)
		return
	}
	logger.V(logging.DEBUG).Info("file metadata stored successfully", "file_id", fileID)

	// Mark as successful to prevent cleanup
	success = true

	common.WriteJSONResponse(w, r, http.StatusOK, &fileObj)
}

func (c *FileAPIHandler) ListFiles(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	logger := logging.FromRequest(r)

	// Parse query parameters
	after := r.URL.Query().Get(common.QueryParamAfter)
	limitStr := r.URL.Query().Get(common.QueryParamLimit)
	order := r.URL.Query().Get(common.QueryParamOrder)
	purposeStr := r.URL.Query().Get(common.QueryParamPurpose)

	// after is the ID of the last file of the previous page (OpenAI cursor).
	// A non-negative integer offset is still accepted for backward compatibility.
	start, afterID, err := common.ParseAfter(after, ucom.FileIDPrefix)
	if err != nil {
		logger.V(logging.DEBUG).Info("invalid after parameter", "after", after)
		apiErr := openai.NewAPIError(
			http.StatusBadRequest,
			"",
			"Invalid after parameter: "+err.Error(),
			nil,
		)
		common.WriteAPIError(w, r, apiErr)
		return
	}

	// Validate and parse limit (default: 20, range: 1-10000)
	limit := defaultListFilesLimit
	if limitStr != "" {
		parsedLimit, err := strconv.Atoi(limitStr)
		if err != nil {
			logger.V(logging.DEBUG).Info("invalid limit parameter", "limit", limitStr)
			apiErr := openai.NewAPIError(
				http.StatusBadRequest,
				"",
				"Invalid limit parameter: must be an integer",
				nil,
			)
			common.WriteAPIError(w, r, apiErr)
			return
		}
		if parsedLimit < 1 || parsedLimit > maxListFilesLimit {
			logger.V(logging.DEBUG).Info("limit out of range", "limit", parsedLimit)
			apiErr := openai.NewAPIError(
				http.StatusBadRequest,
				"",
				fmt.Sprintf("Invalid limit parameter: must be between 1 and %d", maxListFilesLimit),
				nil,
			)
			common.WriteAPIError(w, r, apiErr)
			return
		}
		limit = parsedLimit
	}

	// Validate order (default: desc)
	if order == "" {
		order = "desc"
	} else if order != "asc" && order != "desc" {
		logger.V(logging.DEBUG).Info("invalid order parameter", "order", order)
		apiErr := openai.NewAPIError(
			http.StatusBadRequest,
			"",
			"Invalid order parameter: must be 'asc' or 'desc'",
			nil,
		)
		common.WriteAPIError(w, r, apiErr)
		return
	}

	// Validate purpose if provided
	if purposeStr != "" {
		purpose := openai.FileObjectPurpose(purposeStr)
		if !purpose.IsValid() {
			logger.V(logging.DEBUG).Info("invalid purpose parameter", "purpose", purposeStr)
			apiErr := openai.NewAPIError(
				http.StatusBadRequest,
				"",
				fmt.Sprintf("Invalid purpose '%s'.", purposeStr),
				nil,
			)
			common.WriteAPIError(w, r, apiErr)
			return
		}
	}

	logger.V(logging.DEBUG).Info("list files request", "after", after, "limit", limit, "order", order, "purpose", purposeStr)

	// Query files from database with pagination
	tenantID := common.GetTenantIDFromContext(ctx)
	query := &dbapi.FileQuery{
		BaseQuery: dbapi.BaseQuery{
			TenantID:     tenantID,
			TagSelectors: nil,
			AfterID:      afterID,
			Descending:   order == "desc",
		},
	}
	if purposeStr != "" {
		query.Purpose = purposeStr
	}
	items, _, expectMore, err := c.clients.FileDB.DBGet(ctx, query, true, start, limit)
	if err != nil {
		logger.Error(err, "failed to list files")
		common.WriteInternalServerError(w, r)
		return
	}

	// Extract FileObjects from items
	fileObjects := make([]openai.FileObject, 0, len(items))
	for _, item := range items {
		fileObj, err := converter.DBItemToFile(item)
		if err != nil {
			logger.Error(err, "failed to convert database item to file")
			common.WriteInternalServerError(w, r)
			return
		}
		fileObjects = append(fileObjects, *fileObj)
	}

	// Populate FirstID and LastID
	firstID := ""
	lastID := ""
	if len(fileObjects) > 0 {
		firstID = fileObjects[0].ID
		lastID = fileObjects[len(fileObjects)-1].ID
	}

	// Construct response
	response := openai.ListFilesResponse{
		Object:  "list",
		Data:    fileObjects,
		FirstID: firstID,
		LastID:  lastID,
		HasMore: expectMore,
	}

	common.WriteJSONResponse(w, r, http.StatusOK, response)
}

func (c *FileAPIHandler) RetrieveFile(w http.ResponseWriter, r *http.Request) {
	logger := logging.FromRequest(r)

	item, apiErr := c.getFileItemFromDB(r, "retrieve")
	if apiErr != nil {
		common.WriteAPIError(w, r, *apiErr)
		return
	}

	fileObj, err := converter.DBItemToFile(item)
	if err != nil {
		logger.Error(err, "failed to convert database item to file")
		common.WriteInternalServerError(w, r)
		return
	}

	common.WriteJSONResponse(w, r, http.StatusOK, fileObj)
}

func (c *FileAPIHandler) DownloadFile(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	logger := logging.FromRequest(r)

	item, apiErr := c.getFileItemFromDB(r, "download")
	if apiErr != nil {
		common.WriteAPIError(w, r, *apiErr)
		return
	}

	fileObj, err := converter.DBItemToFile(item)
	if err != nil {
		logger.Error(err, "failed to convert database item to file")
		common.WriteInternalServerError(w, r)
		return
	}
	folderName, err := ucom.GetFolderNameByTenantID(item.TenantID)
	if err != nil {
		logger.Error(err, "failed to get folder name from tenant ID", "tenantID", item.TenantID)
		common.WriteInternalServerError(w, r)
		return
	}

	// Retrieve file content from storage
	storageName := ucom.FileStorageName(fileObj.ID, fileObj.Filename)
	fileReader, fileMeta, err := c.clients.File.Retrieve(ctx, storageName, folderName)
	if err != nil {
		logger.Error(err, "failed to retrieve file content", "storageName", storageName, "folderName", folderName)
		common.WriteInternalServerError(w, r)
		return
	}
	defer fileReader.Close()

	// Set response headers for file download
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", contentDisposition(fileObj.Filename))
	if fileMeta.Size > 0 {
		w.Header().Set("Content-Length", strconv.FormatInt(fileMeta.Size, 10))
	}

	// Stream file content to response
	written, err := io.Copy(w, fileReader)
	if err != nil {
		logger.Error(err, "failed to stream file content", "bytes_written", written)
		return
	}

	logger.Info("file download completed", "bytes_written", written)
}

func (c *FileAPIHandler) DeleteFile(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	logger := logging.FromRequest(r)

	item, apiErr := c.getFileItemFromDB(r, "delete")
	if apiErr != nil {
		common.WriteAPIError(w, r, *apiErr)
		return
	}

	fileObj, err := converter.DBItemToFile(item)
	if err != nil {
		logger.Error(err, "failed to convert database item to file")
		common.WriteInternalServerError(w, r)
		return
	}
	folderName, err := ucom.GetFolderNameByTenantID(item.TenantID)
	if err != nil {
		logger.Error(err, "failed to get folder name from tenant ID", "tenantID", item.TenantID)
		common.WriteInternalServerError(w, r)
		return
	}

	// Delete physical file from storage.
	// ErrNotExist is tolerated so that a retry of a previously half-completed
	// delete (blob gone, metadata still present) can finish successfully.
	storageName := ucom.FileStorageName(fileObj.ID, fileObj.Filename)
	err = c.clients.File.Delete(ctx, storageName, folderName)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		logger.Error(err, "failed to delete physical file", "storageName", storageName, "folderName", folderName)
		common.WriteInternalServerError(w, r)
		return
	}

	// Delete file metadata from database.
	deletedIDs, err := c.clients.FileDB.DBDelete(ctx, []string{fileObj.ID})
	if err != nil {
		logger.Error(err, "failed to delete file metadata")
		common.WriteInternalServerError(w, r)
		return
	}

	logger.V(logging.DEBUG).Info("file deleted successfully", "deleted_ids", deletedIDs)

	// Construct delete response
	deleteResp := openai.FileDeleteResponse{
		ID:      fileObj.ID,
		Object:  "file",
		Deleted: true,
	}

	common.WriteJSONResponse(w, r, http.StatusOK, deleteResp)
}

// contentDisposition builds an attachment Content-Disposition header for filename.
// mime.FormatMediaType quotes it per RFC 2045 and switches to the RFC 2231
// filename* form for non-ASCII names; Go's %q escaping (\u00a0, \t, ...) is
// not a valid HTTP quoted-string, so clients would read those names wrongly.
// Clients that don't read filename* (curl, for one) get an ASCII filename in
// front of it, as RFC 6266 section 5 recommends.
func contentDisposition(filename string) string {
	v := mime.FormatMediaType("attachment", map[string]string{"filename": filename})
	if v == "" {
		return "attachment"
	}
	extended, ok := strings.CutPrefix(v, "attachment; filename*=")
	if !ok {
		return v
	}
	fallback := strings.Map(func(r rune) rune {
		if r < ' ' || r > '~' || r == '"' || r == '\\' {
			return '_'
		}
		return r
	}, filename)
	return fmt.Sprintf("attachment; filename=\"%s\"; filename*=%s", fallback, extended)
}
