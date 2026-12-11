package com.shadowbase.cdc.replay;

import java.util.Map;
import java.util.HashMap;

public class ReplayStats 
{
private final Map<String,Long> appliedCount = new HashMap<>();
private final Map<String,Long> failedCount= new HashMap<>();
private final Map<String,Long> ignoredCount=new HashMap<>();
private final Map<String,Long> waitingCount=new HashMap<>();
private final Map<String,Long> offsetByPartition=new HashMap<>();

public void incrementAppliedCount(String Key)
{
	appliedCount.merge(Key, 1L, Long::sum);
}

public void incrementFailedCount(String Key)
{
	failedCount.merge(Key, 1L, Long::sum);
}
public void incrementignoredCount(String Key)
{
	ignoredCount.merge(Key, 1L, Long::sum);
}
public void incrementwaitingCount(String Key)
{
	waitingCount.merge(Key, 1L, Long::sum);
}
public void setOffset(String partition,Long offset)
{
	offsetByPartition.put(partition, offset);
}




}