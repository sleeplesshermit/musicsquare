// qishui-api: Qishui （汽水音乐） source backend for Jerry's Music Station.
//
// Wraps guohuiyuan/music-lib's soda package: search, lyrics, and full-track
// stream resolution with app-level signing via a remote signer service
// (libmssdk /sign protocol). Encrypted streams are decrypted server-side
// and served with Range support so the browser can seek.
//
// Config via environment:
//   QISHUI_SIGNER_URL    signer endpoint (default https://signer.lingchuanbio.com/sign)
//   QISHUI_SIGNER_TOKEN  signer token (required for full-track signing)
//   QISHUI_COOKIE        Qishui cookie; a placeholder is used when unset
//   PORT                 listen port (default 18095)
//   CACHE_DIR            decrypted-audio cache dir (default ./cache)
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"regexp"

	"github.com/guohuiyuan/music-lib/kugou"
	"github.com/guohuiyuan/music-lib/kuwo"
	"github.com/guohuiyuan/music-lib/migu"
	"github.com/guohuiyuan/music-lib/model"
	"github.com/guohuiyuan/music-lib/netease"
	"github.com/guohuiyuan/music-lib/qq"
	"github.com/guohuiyuan/music-lib/soda"
)

var (
	client   *soda.Soda
	cacheDir string
	locks    sync.Map // trackID -> *sync.Mutex
)

func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func songJSON(s model.Song) map[string]any {
	return map[string]any{
		"id": s.ID, "title": s.Name, "artist": s.Artist, "album": s.Album,
		"cover": s.Cover, "duration": s.Duration, "isVip": s.IsVIP,
	}
}

// resolveInfo caps Qishui at 320k AAC (Safari cannot play FLAC-in-MP4):
// try high (320k) -> higher (128k) -> standard (64k), then best-available
// as a last resort (e.g. preview-only tracks).
func resolveInfo(id string) (*soda.DownloadInfo, error) {
	song := trackSong(id)
	for _, q := range []string{"high", "higher", "standard"} {
		if info, err := client.GetDownloadInfoWithQuality(song, q); err == nil && info != nil {
			return info, nil
		}
	}
	return client.GetDownloadInfo(song)
}

var searchCache sync.Map // key -> {at time.Time, songs []model.Song}
type cacheEntry struct {
	at    time.Time
	songs []model.Song
}

func cachedSearch(key string, fetch func() ([]model.Song, error)) ([]model.Song, error) {
	if v, ok := searchCache.Load(key); ok {
		if e := v.(cacheEntry); time.Since(e.at) < 10*time.Minute {
			return e.songs, nil
		}
	}
	songs, err := fetch()
	if err != nil {
		time.Sleep(1500 * time.Millisecond) // one retry: search endpoints flap
		songs, err = fetch()
	}
	if err == nil {
		searchCache.Store(key, cacheEntry{at: time.Now(), songs: songs})
	}
	return songs, err
}

func handleNeteaseSearch(w http.ResponseWriter, r *http.Request) {
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	if q == "" {
		writeJSON(w, 400, map[string]any{"error": "missing q"})
		return
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > 50 {
		limit = 20
	}
	songs, err := cachedSearch("netease:"+q, func() ([]model.Song, error) {
		return netease.New("").Search(q)
	})
	if err != nil {
		writeJSON(w, 502, map[string]any{"error": err.Error()})
		return
	}
	out := make([]map[string]any, 0, limit)
	for i, s := range songs {
		if i >= limit {
			break
		}
		out = append(out, songJSON(s))
	}
	writeJSON(w, 200, map[string]any{"results": out})
}

func handleSearch(w http.ResponseWriter, r *http.Request) {
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	if q == "" {
		writeJSON(w, 400, map[string]any{"error": "missing q"})
		return
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > 50 {
		limit = 20
	}
	songs, err := cachedSearch("qishui:"+q, func() ([]model.Song, error) {
		return client.Search(q)
	})
	if err != nil {
		writeJSON(w, 502, map[string]any{"error": err.Error()})
		return
	}
	out := make([]map[string]any, 0, limit)
	for i, s := range songs {
		if i >= limit {
			break
		}
		out = append(out, songJSON(s))
	}
	writeJSON(w, 200, map[string]any{"results": out})
}

func trackSong(id string) *model.Song {
	return &model.Song{ID: id, Source: "soda",
		Extra: map[string]string{"track_id": id}}
}

func handleTrack(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.URL.Query().Get("id"))
	if id == "" {
		writeJSON(w, 400, map[string]any{"error": "missing id"})
		return
	}
	song := trackSong(id)
	info, err := resolveInfo(id)
	if err != nil {
		writeJSON(w, 502, map[string]any{"error": err.Error()})
		return
	}
	lrc, _ := client.GetLyrics(song)
	writeJSON(w, 200, map[string]any{
		"id": id, "quality": info.Quality, "bitrate": info.Bitrate,
		"format": info.Format, "preview": info.Preview,
		"duration": info.Duration, "size": info.Size, "lrc": lrc,
		"stream": "/api/qishui/stream?id=" + id,
	})
}

// fetchAudio resolves, downloads and (when needed) decrypts a track,
// caching the plaintext file on disk. Returns the cache file path.
func fetchAudio(id string) (string, *soda.DownloadInfo, error) {
	muAny, _ := locks.LoadOrStore(id, &sync.Mutex{})
	mu := muAny.(*sync.Mutex)
	mu.Lock()
	defer mu.Unlock()

	info, err := resolveInfo(id)
	if err != nil {
		return "", nil, err
	}
	ext := strings.ToLower(strings.TrimSpace(info.Format))
	if ext == "" {
		ext = "m4a"
	}
	name := fmt.Sprintf("%s-%s-%d.%s", id, sanitize(info.Quality), info.Size, ext)
	path := filepath.Join(cacheDir, name)
	if st, err := os.Stat(path); err == nil && st.Size() > 0 {
		return path, info, nil
	}

	req, err := http.NewRequest("GET", info.URL, nil)
	if err != nil {
		return "", info, err
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131 Safari/537.36")
	req.Header.Set("Referer", "https://www.qishui.com/")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", info, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return "", info, fmt.Errorf("audio fetch HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", info, err
	}
	if info.PlayAuth != "" {
		data, err = soda.DecryptAudio(data, info.PlayAuth)
		if err != nil {
			return "", info, fmt.Errorf("decrypt: %w", err)
		}
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0644); err != nil {
		return "", info, err
	}
	if err := os.Rename(tmp, path); err != nil {
		return "", info, err
	}
	return path, info, nil
}

func sanitize(s string) string {
	var b strings.Builder
	for _, c := range s {
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' {
			b.WriteRune(c)
		}
	}
	if b.Len() == 0 {
		return "std"
	}
	return b.String()
}

func handleStream(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.URL.Query().Get("id"))
	if id == "" {
		writeJSON(w, 400, map[string]any{"error": "missing id"})
		return
	}
	path, info, err := fetchAudio(id)
	if err != nil {
		writeJSON(w, 502, map[string]any{"error": err.Error()})
		return
	}
	f, err := os.Open(path)
	if err != nil {
		writeJSON(w, 500, map[string]any{"error": err.Error()})
		return
	}
	defer f.Close()
	st, _ := f.Stat()
	ctype := "audio/mp4"
	switch strings.ToLower(info.Format) {
	case "flac":
		ctype = "audio/flac"
	case "mp3":
		ctype = "audio/mpeg"
	case "ogg":
		ctype = "audio/ogg"
	case "wav":
		ctype = "audio/wav"
	}
	w.Header().Set("Content-Type", ctype)
	w.Header().Set("X-Qishui-Quality", info.Quality)
	w.Header().Set("X-Qishui-Preview", strconv.FormatBool(info.Preview))
	http.ServeContent(w, r, filepath.Base(path), st.ModTime(), f)
}

func main() {
	os.Setenv("QISHUI_LOCAL_SIGNER", "0") // remote signer only; no bdms probing
	signerURL := envOr("QISHUI_SIGNER_URL", "https://signer.lingchuanbio.com/sign")
	token := strings.TrimSpace(os.Getenv("QISHUI_SIGNER_TOKEN"))
	cookie := envOr("QISHUI_COOKIE", "sessionid=placeholder")
	cacheDir = envOr("CACHE_DIR", "./cache")
	if err := os.MkdirAll(cacheDir, 0755); err != nil {
		log.Fatal(err)
	}
	client = soda.NewWithSigner(cookie, signerURL, token)
	discoverSignerIdentity(signerURL, token)

	if len(os.Args) > 2 && os.Args[1] == "test" {
		runTest(strings.Join(os.Args[2:], " "))
		return
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/api/qishui/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"ok": true, "signer": client.HasSigner()})
	})
	mux.HandleFunc("/api/qishui/search", handleSearch)
	mux.HandleFunc("/api/qishui/track", handleTrack)
	mux.HandleFunc("/api/qishui/stream", handleStream)
	mux.HandleFunc("/api/netease/search", handleNeteaseSearch)
	mux.HandleFunc("/api/lyric/borrow", handleLyricBorrow)
	mux.HandleFunc("/api/lyric/bilingual", handleLyricBilingual)
	port := envOr("PORT", "18095")
	log.Printf("qishui-api listening on :%s (signer=%s)", port, signerURL)
	srv := &http.Server{Addr: ":" + port, Handler: mux,
		ReadHeaderTimeout: 10 * time.Second}
	log.Fatal(srv.ListenAndServe())
}

// discoverSignerIdentity aligns the device fingerprint with the signer's own
// device_id. Current libmssdk removed GET /config; the agreed discovery is a
// probe POST /sign whose response carries device_id (same as myMusic does).
// Presetting it via SetAppCredentials keeps music-lib from calling /config.
func discoverSignerIdentity(signerURL, token string) {
	payload := map[string]any{
		"url":    "https://api.qishui.com/luna/pc/track_v2?aid=386088&app_name=luna_pc&device_platform=windows",
		"method": "POST",
		"body":   "",
		"ts_ms":  time.Now().UnixMilli(),
		"headers": map[string]string{
			"User-Agent":             "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131 Safari/537.36",
			"Content-Type":           "application/json; charset=utf-8",
			"Accept":                 "application/json",
			"x-luna-background-type": "foreground",
			"x-luna-is-background-req": "0",
			"x-luna-is-local-user":   "0",
		},
	}
	raw, _ := json.Marshal(payload)
	req, err := http.NewRequest("POST", signerURL, strings.NewReader(string(raw)))
	if err != nil {
		log.Printf("signer identity discovery: %v", err)
		return
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	req.Header.Set("Accept", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := (&http.Client{Timeout: 20 * time.Second}).Do(req)
	if err != nil {
		log.Printf("signer identity discovery: %v", err)
		return
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var parsed struct {
		DeviceID string `json:"device_id"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil || parsed.DeviceID == "" {
		log.Printf("signer identity discovery: no device_id (HTTP %d)", resp.StatusCode)
		return
	}
	client.SetAppCredentials(soda.AppCredentials{
		DeviceID: parsed.DeviceID, IID: parsed.DeviceID, FP: parsed.DeviceID,
	})
	log.Printf("signer identity aligned (device_id %s…)", parsed.DeviceID[:min(4, len(parsed.DeviceID))])
}

func runTest(keyword string) {
	fmt.Println("search:", keyword)
	songs, err := client.Search(keyword)
	if err != nil {
		log.Fatal("search: ", err)
	}
	for i, s := range songs {
		if i >= 5 {
			break
		}
		fmt.Printf("  [%d] id=%s %s - %s (%ds) vip=%v\n", i, s.ID, s.Name, s.Artist, s.Duration, s.IsVIP)
	}
	if len(songs) == 0 {
		log.Fatal("no results")
	}
	id := songs[0].ID
	info, err := resolveInfo(id)
	if err != nil {
		log.Fatal("download info: ", err)
	}
	fmt.Printf("track %s: quality=%s bitrate=%dk format=%s preview=%v duration=%.0fs size=%d encrypted=%v\n",
		id, info.Quality, info.Bitrate, info.Format, info.Preview, info.Duration, info.Size, info.PlayAuth != "")
	path, _, err := fetchAudio(id)
	if err != nil {
		log.Fatal("fetch audio: ", err)
	}
	fmt.Println("audio cached at", path)
	lrc, err := client.GetLyrics(trackSong(id))
	fmt.Printf("lyrics: %d chars, err=%v\n", len(lrc), err)
}

// ---- Cross-source lyrics borrowing (go-music-dl style) ----
// Searches Kugou/Kuwo/Migu for the same title+artist and returns that
// platform's synced lyrics. These three search+lyric paths work from
// Tokyo's IP; NetEase/QQ search do not.

var (
	borrowCache   sync.Map // "title|artist" -> string (lrc, "" = miss)
	bracketRe     = regexp.MustCompile(`\(.*?\)|（.*?）|\[.*?\]`)
	nonNameRe     = regexp.MustCompile(`[^a-z0-9\x{4e00}-\x{9fff}]+`)
	lrcTimestampRe = regexp.MustCompile(`\[\d+:\d+`)
)

func normName(s string) string {
	s = strings.ToLower(s)
	s = bracketRe.ReplaceAllString(s, "")
	s = nonNameRe.ReplaceAllString(s, " ")
	return strings.TrimSpace(s)
}

func namesMatch(a, b string) bool {
	x, y := normName(a), normName(b)
	return x != "" && y != "" && (x == y || strings.Contains(x, y) || strings.Contains(y, x))
}

func borrowFrom(search func(string) ([]model.Song, error),
	lyric func(*model.Song) (string, error), title, artist string) string {
	songs, err := search(title + " " + artist)
	if err != nil {
		return ""
	}
	for i := range songs {
		s := &songs[i]
		if !namesMatch(s.Name, title) || !namesMatch(s.Artist, artist) {
			continue
		}
		lrc, err := lyric(s)
		if err == nil && lrcTimestampRe.MatchString(lrc) {
			return lrc
		}
	}
	return ""
}

func handleLyricBorrow(w http.ResponseWriter, r *http.Request) {
	title := strings.TrimSpace(r.URL.Query().Get("title"))
	artist := strings.TrimSpace(r.URL.Query().Get("artist"))
	if title == "" {
		writeJSON(w, 400, map[string]any{"error": "title required"})
		return
	}
	key := normName(title) + "|" + normName(artist)
	if v, ok := borrowCache.Load(key); ok {
		writeJSON(w, 200, map[string]any{"lrc": v.(string)})
		return
	}
	type result struct{ lrc, source string }
	ch := make(chan result, 3)
	providers := []struct {
		name   string
		search func(string) ([]model.Song, error)
		lyric  func(*model.Song) (string, error)
	}{
		{"kugou", kugou.Search, kugou.GetLyrics},
		{"kuwo", kuwo.Search, kuwo.GetLyrics},
		{"migu", migu.Search, migu.GetLyrics},
	}
	for _, p := range providers {
		go func() { ch <- result{borrowFrom(p.search, p.lyric, title, artist), p.name} }()
	}
	found := result{}
	deadline := time.After(8 * time.Second)
	for i := 0; i < len(providers) && found.lrc == ""; i++ {
		select {
		case res := <-ch:
			if res.lrc != "" {
				found = res
			}
		case <-deadline:
			i = len(providers)
		}
	}
	borrowCache.Store(key, found.lrc)
	writeJSON(w, 200, map[string]any{"lrc": found.lrc, "source": found.source})
}

// Bilingual (orig+trans interleaved verbatim LRC) by platform ID.
// QQ: ?source=qq&mid=<songmid>; NetEase: ?source=netease&id=<songid>.
func handleLyricBilingual(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var song *model.Song
	var get func(*model.Song) (string, error)
	switch q.Get("source") {
	case "qq":
		mid := strings.TrimSpace(q.Get("mid"))
		if mid == "" {
			writeJSON(w, 400, map[string]any{"error": "mid required"})
			return
		}
		song = &model.Song{Source: "qq", ID: mid}
		get = qq.GetLyrics
	case "netease":
		id := strings.TrimSpace(q.Get("id"))
		if id == "" {
			writeJSON(w, 400, map[string]any{"error": "id required"})
			return
		}
		song = &model.Song{Source: "netease", ID: id}
		get = netease.GetLyrics
	default:
		writeJSON(w, 400, map[string]any{"error": "source must be qq or netease"})
		return
	}
	lrc, err := get(song)
	if err != nil {
		writeJSON(w, 200, map[string]any{"lrc": "", "error": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]any{"lrc": lrc})
}
