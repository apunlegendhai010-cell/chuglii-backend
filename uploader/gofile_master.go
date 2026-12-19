package uploader

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/teacat/chaturbate-dvr/server"
)

// GoFileMasterHost is the journal host name for a recording archived on GoFile
// as the TRANSFER copy (used while Uploadg's daily download quota is exhausted).
//
// It is deliberately NOT "GoFile": that name already means the processed file in
// the playback fan-out. Keeping them apart keeps the whole journal unambiguous:
// every recording has exactly one GoFileMaster row (raw master) and, after
// processing, one GoFile row (playback copy).
const GoFileMasterHost = "GoFileMaster"

// goFileWT reproduces the website token that gofile.io/js/wt.obf.js generates:
//
//	sha256("{userAgent}::{language}::{accountToken}::{floor(epoch/14400)}::{salt}")
//
// It MUST be sent as the X-Website-Token header. Verified 2026-12-19 from a
// fleet runner: the same value in ?wt= answers 401 error-notPremium (the static
// token published in config.js is a decoy), while the header is accepted.
// gofile.io rotates the salt, so it is overridable via GOFILE_WT_SALT.
func goFileWT(ua, lang, accountToken string, now time.Time) string {
	salt := strings.TrimSpace(os.Getenv("GOFILE_WT_SALT"))
	if salt == "" {
		salt = "12af056dacea0b"
	}
	win := now.Unix() / 14400
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s::%s::%s::%d::%s", ua, lang, accountToken, win, salt)))
	return hex.EncodeToString(sum[:])
}

const (
	goFileAPIBase = "https://api.gofile.io"
	goFileUA      = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
	goFileLang    = "en-US"
)

// GoFileMasterUploader archives a recording on GoFile as a machine-readable
// transfer copy: guest account -> authenticated upload -> resolve the direct
// download link with the generated website token.
//
// Why GoFile: it is the only tier that is both quota-free for the fleet and
// readable by the processor while Uploadg's daily API download limit is
// exhausted (MewPocket is 5 GiB per user and ~1 MB/s).
type GoFileMasterUploader struct {
	client *http.Client
	mu     sync.Mutex
	token  string
}

func NewGoFileMasterUploader() *GoFileMasterUploader {
	return &GoFileMasterUploader{
		client: &http.Client{
			Timeout: 180 * time.Minute,
			Transport: &http.Transport{
				MaxIdleConns:          32,
				MaxIdleConnsPerHost:   16,
				IdleConnTimeout:       90 * time.Second,
				DisableCompression:    true,
				TLSHandshakeTimeout:   30 * time.Second,
				ResponseHeaderTimeout: 120 * time.Second,
				DialContext:           (&net.Dialer{Timeout: 30 * time.Second}).DialContext,
			},
		},
	}
}

// Configured reports whether the transfer tier can run. GoFile needs no
// credentials (guest accounts are created on demand), so this is always true
// unless the operator turned the tier off.
func (u *GoFileMasterUploader) Configured() bool {
	return strings.TrimSpace(os.Getenv("GOFILE_MASTER_DISABLED")) != "1"
}

// AccountToken returns the guest account token used for uploads, creating one
// on first use. GOFILE_ACCOUNT_TOKEN pins an existing account instead.
func (u *GoFileMasterUploader) AccountToken() (string, error) {
	if t := strings.TrimSpace(os.Getenv("GOFILE_ACCOUNT_TOKEN")); t != "" {
		return t, nil
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.token != "" {
		return u.token, nil
	}
	// Fleet-wide account first: every node must address the SAME account, because
	// resolving a direct link and deleting the transfer copy need the token of
	// the account that uploaded the file. Creating a fresh guest account per node
	// would leave the processor unable to read its peers' files.
	if shared := server.LoadGoFileAccount(); shared != "" {
		u.token = shared
		return u.token, nil
	}
	req, err := http.NewRequest("POST", goFileAPIBase+"/accounts", nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", goFileUA)
	resp, err := u.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("gofile: create guest account: %w", err)
	}
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
	resp.Body.Close()
	if resp.StatusCode != 200 {
		return "", fmt.Errorf("gofile: create guest account: status %d: %s", resp.StatusCode, snippet(b))
	}
	var out struct {
		Data struct {
			Token string `json:"token"`
		} `json:"data"`
	}
	if err := json.Unmarshal(b, &out); err != nil || out.Data.Token == "" {
		return "", fmt.Errorf("gofile: create guest account: %s", snippet(b))
	}
	tok := out.Data.Token
	u.token = tok
	// The processor needs the same account to resolve/delete the transfer copy.
	if perr := server.PublishGoFileAccount(tok); perr != nil {
		// Non-fatal: uploads still work, only post-fan-out cleanup is limited.
		_ = perr
	}
	return u.token, nil
}

// UploadWithProgress uploads the file and returns the resolved DIRECT download
// link (the /files-style URL the processor can GET).
func (u *GoFileMasterUploader) UploadWithProgress(filePath string, progress ProgressFunc) (string, error) {
	if !u.Configured() {
		return "", fmt.Errorf("gofile master: disabled")
	}
	release, ok := acquireHostSem("GoFileMaster")
	if !ok {
		return "", fmt.Errorf("gofile master: upload slot busy — host saturated, skipped this attempt (deadline exceeded)")
	}
	defer release()

	token, err := u.AccountToken()
	if err != nil {
		return "", err
	}

	// 1. pick an upload server
	server, err := u.bestServer()
	if err != nil {
		return "", err
	}

	// 2. upload the file owned by our account
	code, parentCode, contentID, err := u.uploadFile(server, filePath, token, progress)
	if err != nil {
		return "", err
	}
	if parentCode == "" {
		parentCode = code
	}

	// 3. resolve the direct link (guests are rate limited: back off and retry)
	link, err := u.ResolveDirectLink(parentCode, code, contentID, token)
	if err != nil {
		return "", err
	}
	if progress != nil {
		if st, serr := os.Stat(filePath); serr == nil {
			progress("GoFileMaster", st.Size(), st.Size())
		}
	}
	return link, nil
}

func (u *GoFileMasterUploader) bestServer() (string, error) {
	req, _ := http.NewRequest("GET", goFileAPIBase+"/servers", nil)
	req.Header.Set("User-Agent", goFileUA)
	resp, err := u.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("gofile: servers: %w", err)
	}
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
	resp.Body.Close()
	var out struct {
		Data struct {
			Servers []struct {
				Name string `json:"name"`
			} `json:"servers"`
		} `json:"data"`
	}
	if err := json.Unmarshal(b, &out); err != nil || len(out.Data.Servers) == 0 {
		return "", fmt.Errorf("gofile: no upload server: %s", snippet(b))
	}
	return out.Data.Servers[0].Name, nil
}

func (u *GoFileMasterUploader) uploadFile(server, filePath, token string, progress ProgressFunc) (code, parentCode, contentID string, err error) {
	f, err := os.Open(filePath)
	if err != nil {
		return "", "", "", fmt.Errorf("gofile: open file: %w", err)
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return "", "", "", fmt.Errorf("gofile: stat file: %w", err)
	}

	pr, pw := io.Pipe()
	mw := multipart.NewWriter(pw)
	go func() {
		defer pw.Close()
		part, werr := mw.CreateFormFile("file", filepath.Base(filePath))
		if werr != nil {
			mw.Close()
			return
		}
		reader := io.Reader(f)
		if progress != nil {
			reader = NewProgressReaderWithCallback(f, fi.Size(), "GoFileMaster", progress)
		}
		buf := make([]byte, 4*1024*1024)
		if _, cerr := io.CopyBuffer(part, reader, buf); cerr != nil {
			mw.Close()
			return
		}
		mw.Close()
	}()

	url := fmt.Sprintf("https://%s.gofile.io/contents/uploadfile", server)
	req, err := http.NewRequest("POST", url, pr)
	if err != nil {
		return "", "", "", err
	}
	req.Header.Set("User-Agent", goFileUA)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.ContentLength = -1

	resp, err := u.client.Do(req)
	if err != nil {
		return "", "", "", fmt.Errorf("gofile: upload: %w", err)
	}
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 16384))
	resp.Body.Close()
	if resp.StatusCode != 200 {
		return "", "", "", fmt.Errorf("gofile: upload status %d: %s", resp.StatusCode, snippet(b))
	}
	var out struct {
		Data struct {
			Code             string `json:"code"`
			ParentFolderCode string `json:"parentFolderCode"`
			ID               string `json:"id"`
		} `json:"data"`
	}
	if jerr := json.Unmarshal(b, &out); jerr != nil || out.Data.Code == "" {
		return "", "", "", fmt.Errorf("gofile: upload response: %s", snippet(b))
	}
	return out.Data.Code, out.Data.ParentFolderCode, out.Data.ID, nil
}

// ResolveDirectLink asks /contents for the file and returns its direct download
// URL. Guests are rate limited, so a 429 is retried with a growing pause.
func (u *GoFileMasterUploader) ResolveDirectLink(parentCode, code, contentID, token string) (string, error) {
	for _, apiCode := range []string{parentCode, code} {
		if apiCode == "" {
			continue
		}
		url := fmt.Sprintf("%s/contents/%s?contentFilter=&page=1&pageSize=1000&sortField=name&sortDirection=1", goFileAPIBase, apiCode)
		for attempt := 0; attempt < 5; attempt++ {
			req, _ := http.NewRequest("GET", url, nil)
			setGoFileHeaders(req, token, true)
			resp, err := u.client.Do(req)
			if err != nil {
				time.Sleep(time.Duration(2+attempt*2) * time.Second)
				continue
			}
			b, _ := io.ReadAll(io.LimitReader(resp.Body, 65536))
			resp.Body.Close()
			if resp.StatusCode == 429 || strings.Contains(string(b), "error-rateLimit") {
				time.Sleep(time.Duration(5+attempt*5) * time.Second)
				continue
			}
			var out struct {
				Data struct {
					Children map[string]struct {
						Link string `json:"link"`
						ID   string `json:"id"`
					} `json:"children"`
				} `json:"data"`
			}
			if jerr := json.Unmarshal(b, &out); jerr != nil {
				return "", fmt.Errorf("gofile: contents response: %s", snippet(b))
			}
			for _, ch := range out.Data.Children {
				if ch.Link != "" && (contentID == "" || ch.ID == contentID || len(out.Data.Children) == 1) {
					return ch.Link, nil
				}
			}
			for _, ch := range out.Data.Children {
				if ch.Link != "" {
					return ch.Link, nil
				}
			}
			return "", fmt.Errorf("gofile: contents had no downloadable child: %s", snippet(b))
		}
	}
	return "", fmt.Errorf("gofile: could not resolve a direct link for %s", code)
}

// DeleteContent removes a transfer copy once the recording is safe on the
// permanent archive. Verified live 2026-12-19: the delete is
// `DELETE /contents` with a JSON body {"contentsId": "<file id>"} — the
// /contents/{id} form answers 404. Best effort: GoFile also expires untouched
// files on its own.
func (u *GoFileMasterUploader) DeleteContent(contentID, token string) error {
	if contentID == "" || token == "" {
		return fmt.Errorf("gofile: delete needs content id and account token")
	}
	body, _ := json.Marshal(map[string]string{"contentsId": contentID})
	req, err := http.NewRequest("DELETE", goFileAPIBase+"/contents", strings.NewReader(string(body)))
	if err != nil {
		return err
	}
	setGoFileHeaders(req, token, false)
	req.Header.Set("Content-Type", "application/json")
	resp, err := u.client.Do(req)
	if err != nil {
		return fmt.Errorf("gofile: delete: %w", err)
	}
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("gofile: delete status %d: %s", resp.StatusCode, snippet(b))
	}
	if !strings.Contains(string(b), `"status":"ok"`) {
		return fmt.Errorf("gofile: delete refused: %s", snippet(b))
	}
	return nil
}

// setGoFileHeaders sets the headers gofile.io requires on authenticated API
// calls: the bearer account token, the X-BL language, and (for listings) the
// generated X-Website-Token — plus the accountToken cookie GoFile's own web
// client sends alongside them.
func setGoFileHeaders(req *http.Request, token string, withWebsiteToken bool) {
	req.Header.Set("User-Agent", goFileUA)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-BL", goFileLang)
	if withWebsiteToken {
		req.Header.Set("X-Website-Token", goFileWT(goFileUA, goFileLang, token, time.Now()))
	}
	req.Header.Set("Cookie", strings.Join([]string{"accountToken", token}, "="))
}
