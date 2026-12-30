package main

import (
	"context"
	"fmt"
	"strings"
)

type ownerCommand struct {
	resource Resource
	name     string
	options  OwnerOptions
	remove   bool
}

func (cmd *ownerCommand) option(arg, flag, value string) error {
	switch {
	case flag == "--owner":
		parts := strings.SplitN(value, ",", 5)
		if len(parts) != 4 || parts[2] == "" {
			return fmt.Errorf("expected --owner=VERSION,KIND,NAMESPACE,NAME")
		}
		if parts[2] == "-" {
			parts[2] = ""
		}
		cmd.resource, cmd.name = Resource{parts[0], parts[1], parts[2]}, parts[3]
	case arg == "--controller":
		cmd.options.Controller = true
	case !cmd.remove && flag == "--block-owner-deletion" && (value == "true" || value == "false"):
		block := value == "true"
		cmd.options.BlockOwnerDeletion = &block
	default:
		return fmt.Errorf("invalid owner reference flag %s", flag)
	}
	return nil
}

func (cmd *ownerCommand) run(ctx context.Context, c *OperatorClient, resource Resource, name string) (OwnerChange, error) {
	owner, err := c.Get(ctx, cmd.resource, cmd.name)
	if err != nil {
		return OwnerChange{}, err
	}
	if _, err := ownerMetadata(owner, cmd.remove); err != nil {
		return OwnerChange{}, err
	}
	child, err := c.Get(ctx, resource, name)
	if err != nil {
		return OwnerChange{}, err
	}
	if cmd.remove {
		return c.RemoveOwnerReference(ctx, owner, child, cmd.options.Controller)
	}
	return c.SetOwnerReference(ctx, owner, child, cmd.options)
}
