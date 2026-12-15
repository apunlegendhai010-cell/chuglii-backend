// probevariants enumerates every variant in a cb.xxx room's HLS master
// playlist and shows what the recorder's picker would choose for a given
// target resolution.  Use it to verify 4K (2160p) capture whenever a room
// that advertises 4K goes live:
//
//	go run ./cmd/probevariants -rooms <user1>,<user2>
//	go run ./cmd/probevariants -rooms <user> -res 2160 -fr 60
//
// The tool performs ONE master fetch per room: cb.xxx LL-HLS tokens are
// single-use, so a second fetch fails with "session expired" — that is a
// property of the edge, not a bug.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/grafov/m3u8"
	"github.com/teacat/chaturbate-dvr/chaturbate"
	"github.com/teacat/chaturbate-dvr/entity"
	"github.com/teacat/chaturbate-dvr/internal"
	"github.com/teacat/chaturbate-dvr/server"
)

func main() {
	rooms := flag.String("rooms", "", "comma-separated usernames")
	res := flag.Int("res", 2160, "target resolution (height)")
	fr := flag.Int("fr", 60, "target framerate")
	flag.Parse()
	if *rooms == "" {
		fmt.Println("usage: probevariants -rooms user1,user2 [-res 2160] [-fr 60]")
		os.Exit(1)
	}

	server.Config = &entity.Config{
		Domain: "https://www.cb.xxx/",
		Debug:  false,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second*time.Duration(strings.Count(*rooms, ",")+1))
	defer cancel()

	client := internal.NewReq()
	media := internal.NewMediaReq()
	for _, username := range strings.Split(*rooms, ",") {
		username = strings.TrimSpace(username)
		if username == "" {
			continue
		}
		fmt.Printf("=== %s ===\n", username)
		stream, status, err := chaturbate.FetchStream(ctx, client, username, nil)
		if err != nil {
			fmt.Printf("  fetchStream: %v (status=%s)\n", err, status)
			continue
		}
		body, err := media.Get(ctx, stream.HLSSource)
		if err != nil {
			fmt.Printf("  master fetch: %v\n", err)
			continue
		}
		p, _, err := m3u8.DecodeFrom(strings.NewReader(body), true)
		if err != nil {
			fmt.Printf("  master decode: %v\n", err)
			continue
		}
		master, ok := p.(*m3u8.MasterPlaylist)
		if !ok {
			fmt.Println("  NOT a master playlist (media playlist?) — recorder would fall back to the picker's error path")
			continue
		}
		type variant struct {
			height, framerate int
			uri               string
		}
		var vs []variant
		for _, v := range master.Variants {
			parts := strings.SplitN(v.Resolution, "x", 2)
			if len(parts) != 2 {
				continue
			}
			h, err := strconv.Atoi(parts[1])
			if err != nil {
				continue
			}
			frv := 30
			if v.FrameRate >= 59.0 || strings.Contains(v.Name, "FPS:60.0") {
				frv = 60
			}
			vs = append(vs, variant{h, frv, v.URI})
		}
		sort.Slice(vs, func(i, j int) bool { return vs[i].height > vs[j].height })
		fmt.Printf("  master offers %d variants:\n", len(vs))
		for _, v := range vs {
			cut := v.uri
			if len(cut) > 60 {
				cut = cut[:60]
			}
			fmt.Printf("    %dp @%dfps  %s\n", v.height, v.framerate, cut)
		}
		if len(vs) == 0 {
			continue
		}
		// Mirror PickPlaylist's choice: exact height match, else highest
		// below target, else lowest above it.
		picked := vs[0]
		exact := false
		for _, v := range vs {
			if v.height == *res {
				picked = v
				exact = true
				break
			}
		}
		if !exact {
			below := -1
			above := -1
			for _, v := range vs {
				if v.height < *res && v.height > below {
					below = v.height
					picked = v
				}
				if above == -1 || (v.height > *res && v.height < above) {
					above = v.height
					if below == -1 {
						picked = v
					}
				}
			}
		}
		fmt.Printf("  PICKER would choose: %dp @%dfps (target %dp@%dfps)%s\n",
			picked.height, picked.framerate, *res, *fr,
			ternary(picked.height >= 2160, "  ← 4K CAPTURE", ""))
	}
}

func ternary(cond bool, a, b string) string {
	if cond {
		return a
	}
	return b
}
