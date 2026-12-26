package control

import (
	"bytes"
	"fmt"
	"regexp"

	"go.yaml.in/yaml/v3"
)

const masked = "********"

var (
	// bcryptPattern also finds hashes that the YAML structure does not reveal,
	// such as an old one in a comment.
	bcryptPattern   = regexp.MustCompile(`\$2[abxy]?\$\d\d\$[./A-Za-z0-9]{53}`)
	userinfoPattern = regexp.MustCompile(`(https?://)[^/\s"'@]+@`)
)

// maskConfig returns the YAML file without its secrets.
func maskConfig(raw []byte) ([]byte, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	if doc.Kind == 0 { // an empty file
		return nil, nil
	}
	maskNode(&doc)
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(2)
	if err := enc.Encode(&doc); err != nil {
		return nil, fmt.Errorf("encode config: %w", err)
	}
	text := bcryptPattern.ReplaceAllLiteral(out.Bytes(), []byte(masked))
	return userinfoPattern.ReplaceAll(text, []byte("${1}"+masked+"@")), nil
}

func maskNode(n *yaml.Node) {
	if n.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(n.Content); i += 2 {
			if n.Content[i].Value != "password_hash" {
				continue
			}
			value := n.Content[i+1]
			if value.Kind == yaml.AliasNode {
				value = value.Alias
			}
			if value.Value != "" {
				value.Value, value.Tag = masked, "!!str"
			}
		}
	}
	for _, child := range n.Content {
		maskNode(child)
	}
}
