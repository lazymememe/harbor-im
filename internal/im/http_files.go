package im

import "net/http"

type InitiateFileRequest struct {
	Name string `json:"name"`
	MIME string `json:"mime"`
	Size int64  `json:"size"`
}

func (g *Gateway) handleInitiateFile(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	var req InitiateFileRequest
	if err := decodeJSONBody(r, &req); err != nil {
		return nil, err
	}
	return g.InitiateFile(r.Context(), bearer(r), InitiateFileCommand(req))
}

func (g *Gateway) handleGetFileMetadata(r *http.Request) (any, error) {
	if err := validateQuery(r); err != nil {
		return nil, err
	}
	fileID := r.PathValue("file_id")
	return g.GetFileMetadata(r.Context(), bearer(r), GetFileMetadataCommand{FileID: fileID})
}
