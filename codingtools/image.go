package codingtools

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"image"
	_ "image/gif"
	"image/jpeg"
	"image/png"
	"io"
	"math"

	"github.com/tsukisic/dura/agent"
	_ "golang.org/x/image/bmp"
	_ "golang.org/x/image/webp"
)

const (
	imageMaxSide    = 2000
	imageMaxEncoded = 9 * 1024 * 1024 / 2
	imageMaxPayload = imageMaxEncoded / 4 * 3
)

func imageType(header []byte) string {
	switch {
	case len(header) >= 3 && bytes.Equal(header[:3], []byte{0xff, 0xd8, 0xff}):
		if len(header) < 4 || header[3] != 0xf7 {
			return "image/jpeg"
		}
	case len(header) >= 16 && bytes.HasPrefix(header, []byte("\x89PNG\r\n\x1a\n")) && string(header[8:16]) == "\x00\x00\x00\rIHDR":
		for chunk := header[8:]; len(chunk) >= 8; {
			switch string(chunk[4:8]) {
			case "acTL":
				return ""
			case "IDAT":
				return "image/png"
			}
			size := int64(binary.BigEndian.Uint32(chunk)) + 12
			if size > int64(len(chunk)) {
				break
			}
			chunk = chunk[size:]
		}
		return "image/png"
	case bytes.HasPrefix(header, []byte("GIF87a")), bytes.HasPrefix(header, []byte("GIF89a")):
		return "image/gif"
	case len(header) >= 12 && string(header[:4]) == "RIFF" && string(header[8:12]) == "WEBP":
		return "image/webp"
	case len(header) >= 26 && string(header[:2]) == "BM":
		dibSize := int(binary.LittleEndian.Uint32(header[14:18]))
		offset := int(binary.LittleEndian.Uint32(header[10:14]))
		fileSize := int(binary.LittleEndian.Uint32(header[2:6]))
		plane := 26
		if dibSize == 12 {
			plane = 22
		} else if dibSize < 40 || dibSize > 124 {
			return ""
		}
		if len(header) >= plane+4 && offset >= 14+dibSize && (fileSize == 0 || offset < fileSize) &&
			binary.LittleEndian.Uint16(header[plane:]) == 1 {
			switch binary.LittleEndian.Uint16(header[plane+2:]) {
			case 1, 4, 8, 16, 24, 32:
				return "image/bmp"
			}
		}
	}
	return ""
}

func readImage(ctx context.Context, reader io.Reader, mimeType string) ([]agent.Block, error) {
	const maxSourceBytes = 64 * 1024 * 1024
	const maxPixels = 64 * 1024 * 1024
	originalType := mimeType
	note := "Read image file [" + mimeType + "]"
	omitted := "[Image omitted: could not be resized below the inline image size limit.]"
	if mimeType == "image/bmp" {
		omitted = "[Image omitted: could not be converted to a supported inline image format.]"
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(reader, maxSourceBytes+1))
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(data) > maxSourceBytes {
		return textResult(note + "\n" + omitted), nil
	}
	config, _, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil || config.Width <= 0 || config.Height <= 0 || int64(config.Width)*int64(config.Height) > maxPixels {
		return textResult(note + "\n" + omitted), nil //nolint:nilerr // unreadable or oversized image is omitted with a text note
	}

	width, height := config.Width, config.Height
	displayWidth, displayHeight := width, height
	resized := width > imageMaxSide || height > imageMaxSide || len(data) >= imageMaxPayload
	if resized || mimeType == "image/bmp" {
		img, _, err := image.Decode(bytes.NewReader(data))
		if err != nil {
			return textResult(note + "\n" + omitted), nil //nolint:nilerr // undecodable image is omitted with a text note
		}
		if !resized {
			var pngData bytes.Buffer
			if err := png.Encode(&pngData, img); err != nil {
				return nil, err
			}
			data, mimeType = pngData.Bytes(), "image/png"
			resized = len(data) >= imageMaxPayload
		}
		if resized {
			scale := min(1, float64(imageMaxSide)/float64(max(width, height)))
			displayWidth = max(1, int(math.Round(float64(width)*scale)))
			displayHeight = max(1, int(math.Round(float64(height)*scale)))
			data, mimeType, err = encodeResized(ctx, img, displayWidth, displayHeight)
			if err != nil {
				return nil, err
			}
		}
	}
	if len(data) >= imageMaxPayload {
		return textResult(note + "\n" + omitted), nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	note = "Read image file [" + mimeType + "]"
	if originalType == "image/bmp" {
		note += fmt.Sprintf("\n[Image converted from %s to %s.]", originalType, mimeType)
	}
	if resized {
		note += fmt.Sprintf("\n[Image: original %dx%d, displayed at %dx%d. Multiply coordinates by %.2f to map to original image.]",
			width, height, displayWidth, displayHeight, float64(width)/float64(displayWidth))
	}
	return append(textResult(note), agent.Block{Type: "image", MIMEType: mimeType, Data: base64.StdEncoding.EncodeToString(data)}), nil
}

func encodeResized(ctx context.Context, src image.Image, width, height int) ([]byte, string, error) {
	bounds := src.Bounds()
	dst := image.NewNRGBA(image.Rect(0, 0, width, height))
	for y := 0; y < height; y++ {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		for x := 0; x < width; x++ {
			dst.Set(x, y, src.At(bounds.Min.X+x*bounds.Dx()/width, bounds.Min.Y+y*bounds.Dy()/height))
		}
	}
	var pngData, jpegData bytes.Buffer
	if err := png.Encode(&pngData, dst); err != nil {
		return nil, "", err
	}
	if err := jpeg.Encode(&jpegData, dst, &jpeg.Options{Quality: 80}); err != nil {
		return nil, "", err
	}
	if pngData.Len() <= jpegData.Len() && pngData.Len() < imageMaxPayload {
		return pngData.Bytes(), "image/png", nil
	}
	if jpegData.Len() < imageMaxPayload {
		return jpegData.Bytes(), "image/jpeg", nil
	}
	jpegData.Reset()
	if err := jpeg.Encode(&jpegData, dst, &jpeg.Options{Quality: 40}); err != nil {
		return nil, "", err
	}
	return jpegData.Bytes(), "image/jpeg", nil
}
