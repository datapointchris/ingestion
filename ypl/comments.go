package ypl

import (
	"context"
	"fmt"
	"net/http"

	"github.com/datapointchris/ingestion/comments"
	"github.com/datapointchris/ingestion/modelport"
)

// CommentsSource reads a video's top comments through ypl, for the comments
// stage.
var CommentsSource = comments.Source{
	MediaType: MediaTypeVideo,
	Open:      func(api string, client *http.Client) comments.Reader { return commentsReader{NewClient(api, client)} },
}

type commentsReader struct{ client *Client }

// Comments reads the top comments of the video keyed youtube/<id>. It marks a
// failed read as classify reads it: one that no wait clears as
// modelport.ErrRefused, and one that waits on ypl as comments.ErrSourceWaits.
func (r commentsReader) Comments(ctx context.Context, key string) (comments.Read, error) {
	id, err := videoID(key)
	if err != nil {
		return comments.Read{}, err
	}
	answer, err := r.client.Comments(ctx, id)
	if err != nil {
		switch f := classify(err); {
		case f.Final:
			err = fmt.Errorf("%w: %w", modelport.ErrRefused, err)
		case f.Wait > 0:
			err = fmt.Errorf("%w: %w", comments.ErrSourceWaits, err)
		}
		return comments.Read{}, err
	}
	read := comments.Read{Disabled: answer.CommentsDisabled}
	for _, c := range answer.Comments {
		read.Threads = append(read.Threads, comments.Thread{Text: c.Text, Likes: c.LikeCount})
	}
	return read, nil
}
