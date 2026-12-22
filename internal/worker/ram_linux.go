package worker

import (
	"context"
	"os"
)

func hostRAM(_ context.Context) (available, total int64, known bool) { return linuxRAM(os.DirFS("/")) }
