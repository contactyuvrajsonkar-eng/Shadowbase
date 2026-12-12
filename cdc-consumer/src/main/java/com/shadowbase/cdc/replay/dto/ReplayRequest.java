package com.shadowbase.cdc.replay.dto;

import jakarta.validation.constraints.NotNull;

public record ReplayRequest (@NotNull String action)
{
	

}
