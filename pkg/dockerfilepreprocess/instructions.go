package dockerfilepreprocess

import (
	"encoding/json"
	"fmt"
	"path"
	"strings"

	"github.com/moby/buildkit/frontend/dockerfile/parser"
	"github.com/moby/buildkit/frontend/dockerfile/shell"
	"mvdan.cc/sh/v3/syntax"
)

// Only interpret legacy RUN redirects when the stage uses shell syntax.
// A FROM referencing an earlier stage inherits its SHELL, while an external
// base image has no locally known override. ONBUILD does not run in this stage.
type stageInterpreter struct {
	name   string
	custom bool
	stages map[string]bool
}

func (s *stageInterpreter) observe(instruction, command string) {
	switch instruction {
	case "FROM":
		if s.name != "" {
			if s.stages == nil {
				s.stages = make(map[string]bool)
			}
			s.stages[s.name] = s.custom
		}
		s.name, s.custom = "", false
		// The base image and optional alias follow any FROM flags.
		args := strings.Fields(command)
		if n := len(args); n >= 3 && strings.EqualFold(args[n-2], "as") {
			s.name = strings.ToLower(args[n-1])
			args = args[:n-2]
		}
		if len(args) > 0 {
			s.custom = s.stages[strings.ToLower(args[len(args)-1])]
		}
	case "SHELL":
		var args []string
		if json.Unmarshal([]byte(command), &args) != nil || len(args) == 0 {
			return // The frontend validates the instruction.
		}
		interpreter := path.Base(args[0])
		if len(args) > 1 && (interpreter == "env" || interpreter == "busybox") {
			interpreter = path.Base(args[1])
		}
		switch interpreter {
		case "sh", "bash", "ash", "dash", "ksh", "mksh", "zsh":
			s.custom = false
		default:
			s.custom = true
		}
	}
}

func splitInstruction(header string) (string, string) {
	header = strings.TrimSpace(header)
	if pos := strings.IndexAny(header, " \t"); pos >= 0 {
		return strings.ToUpper(header[:pos]), strings.TrimSpace(header[pos+1:])
	}
	return strings.ToUpper(header), ""
}

// instructionHeader joins Dockerfile continuations, not shell statements. Keep
// source line ranges separately so pass-through instructions remain byte exact.
func instructionHeader(lines []string, start int, escape byte) (string, int) {
	var header strings.Builder
	for end := start; end < len(lines); end++ {
		line := strings.TrimRight(lines[end], "\r\n")
		if strings.HasPrefix(strings.TrimSpace(line), "#") || strings.TrimSpace(line) == "" {
			if end == start {
				return line, end
			}
			continue
		}
		trimmed := strings.TrimRight(line, " \t")
		n := len(trimmed)
		continued := n > 0 && trimmed[n-1] == escape && (n == 1 || trimmed[n-2] != escape)
		if continued {
			header.WriteString(trimmed[:n-1])
		} else {
			header.WriteString(line)
			return header.String(), end
		}
	}
	return header.String(), len(lines) - 1
}

// CMD uses BuildKit's RUN flag and JSON parsing rules without trying to
// consume heredoc bodies, which are still in the original source lines.
func heredocArguments(command string, escape byte) (string, error) {
	if !strings.Contains(command, "<<") || json.Valid([]byte(command)) {
		return "", nil
	}
	if !strings.HasPrefix(command, "--") {
		return command, nil
	}
	parsed, err := parser.Parse(strings.NewReader("# escape=" + string(escape) + "\nCMD " + command + "\n"))
	if err != nil {
		return "", err
	}
	node := parsed.AST.Children[0]
	if node.Attributes["json"] || node.Next == nil {
		return "", nil
	}
	return node.Next.Value, nil
}

// instructionHeredocs inspects shell redirection nodes, rather than searching
// text for <<. Quoted strings, here-strings and arithmetic shifts are not
// heredocs. Parsing only the header intentionally leaves heredoc bodies absent;
// the returned partial AST still contains their redirects. Dockerfile body
// boundaries and missing terminators are validated separately.
func instructionHeredocs(command string) ([]parser.Heredoc, error) {
	file, shellErr := syntax.NewParser().Parse(strings.NewReader(command), "")
	var docs []parser.Heredoc
	var parseErr error
	syntax.Walk(file, func(node syntax.Node) bool {
		redirect, ok := node.(*syntax.Redirect)
		if !ok || (redirect.Op != syntax.Hdoc && redirect.Op != syntax.DashHdoc) || redirect.Word == nil {
			return true
		}
		token := redirect.Op.String() + " " + command[redirect.Word.Pos().Offset():redirect.Word.End().Offset()]
		doc, err := parser.ParseHeredoc(token)
		if err != nil {
			parseErr = err
		} else if doc != nil {
			docs = append(docs, *doc)
		}
		return false
	})
	if len(docs) == 0 && shellErr != nil {
		return nil, fmt.Errorf("cannot validate heredoc header: %w; use native COPY heredoc with separate RUN instructions", shellErr)
	}
	return docs, parseErr
}

// COPY, ADD and RUN with a custom interpreter only need Dockerfile-level
// heredoc boundaries. A filename or expression containing << is not a redirect.
func dockerfileHeredocs(instruction, command string) ([]parser.Heredoc, error) {
	lex := shell.NewLex('\\')
	lex.RawQuotes, lex.RawEscapes, lex.SkipUnsetEnv = true, true, true
	words, err := lex.ProcessWords(command, shell.EnvsFromSlice(nil))
	// Match BuildKit's heredocsFromLine for custom RUN commands. Their
	// quoting rules need not match the Dockerfile shell lexer.
	if err != nil && instruction != "RUN" {
		return nil, err
	}
	var docs []parser.Heredoc
	for _, word := range words {
		doc, err := parser.ParseHeredoc(word)
		if err != nil {
			return nil, err
		}
		if doc != nil {
			docs = append(docs, *doc)
		}
	}
	return docs, nil
}

// Native RUN <<EOF scripts belong to the selected Dockerfile frontend. Keep
// them intact, including RUN flags; compatibility rewriting is only for cat.
func nativeRunHeredoc(command string) bool {
	return strings.HasPrefix(command, "<<") && !strings.HasPrefix(command, "<<<")
}
