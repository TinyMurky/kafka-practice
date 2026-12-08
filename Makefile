default: help

.PHONY: help
help: ## 呈現 help 選單
	@echo "Usage: make [target] [VARIABLE=value]"
	@echo ""
	@echo "Variables:"
	@awk 'BEGIN {FS = " [?:]?=.*?## "        } \
		/^[a-zA-Z_-]+ [?:]?=.*?## / { \
			printf "  \033[32m%-20s\033[0m %s\n", $$1, $$2 \
		}' $(MAKEFILE_LIST)
	@echo ""
	@echo "Targets:"
	@awk 'BEGIN {FS = ":.*?## "            } \
		/^[a-zA-Z_-]+:.*?## / { \
			printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2 \
		}' $(MAKEFILE_LIST)
