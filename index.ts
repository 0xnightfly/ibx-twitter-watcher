import axios from "axios";
import * as dotenv from "dotenv";
import * as fs from "fs/promises";
import { setIntervalAsync, clearIntervalAsync } from "set-interval-async";

// Load environment variables
dotenv.config();

// Configuration
const X_API_V2_BASE_URL = "https://api.x.com/2";
const X_BEARER_TOKEN = process.env.X_BEARER_TOKEN || "";
const LAST_ID_FILE = "./last_id.txt";
const POLL_INTERVAL_MS = 1200 * 1000; // Fallback polling every 60 seconds
const MAX_STREAM_RECONNECT_ATTEMPTS = 5;
const X_BOT_BACKEND_URL = process.env.X_BOT_BACKEND_URL || "";
const LOGGED_USER_ID = "577336860";

// Interface for X v2 Tweet
interface XTweet {
  id: string;
  text: string;
  author_id: string;
  created_at: string;
  in_reply_to_user_id?: string;
}

// Interface for Stream Tweet (includes user data)
interface StreamTweet {
  data: XTweet;
  includes?: {
    users?: { id: string; username: string; name: string }[];
  };
}

// Interface for Search Response
interface SearchResponse {
  data?: XTweet[];
  includes?: {
    users?: { id: string; username: string; name: string }[];
  };
  meta?: {
    newest_id?: string;
    result_count: number;
  };
}

// Rate limit tracking
interface RateLimitStatus {
  remaining: number;
  reset: number; // Unix timestamp (seconds)
}

// Load last fetched tweet ID
async function loadLastId(): Promise<string | null> {
  try {
    return await fs.readFile(LAST_ID_FILE, "utf8");
  } catch (error) {
    return null;
  }
}

// Save last fetched tweet ID
async function saveLastId(id: string): Promise<void> {
  try {
    await fs.writeFile(LAST_ID_FILE, id);
  } catch (error) {
    console.error("Error saving last ID:", error);
  }
}

// Wait for rate limit reset with exponential backoff
async function waitForRateLimitReset(
  resetTime: number,
  attempt: number = 1
): Promise<void> {
  const now = Math.floor(Date.now() / 1000);
  const delay = Math.max((resetTime - now) * 1000, 0) + attempt * 1000;
  console.log(`Rate limit hit. Waiting ${delay / 1000} seconds...`);
  return new Promise((resolve) => setTimeout(resolve, delay));
}

// Fetch user ID by handle (needed for streaming rules)
async function getUserId(accountHandle: string): Promise<string | null> {
  try {
    const cleanHandle = accountHandle.startsWith("@")
      ? accountHandle.slice(1)
      : accountHandle;
    const response: Axios.AxiosXHR<{ data: { id: string } }> = await axios.get(
      `${X_API_V2_BASE_URL}/users/by/username/${cleanHandle}`,
      {
        headers: { Authorization: `Bearer ${X_BEARER_TOKEN}` },
      }
    );
    return response.data.data.id;
  } catch (error: any) {
    console.error("Error fetching user ID:", error.message);
    return null;
  }
}

// Check if a tweet should trigger an auto-reply
function shouldReplyToTweet(
  tweet: XTweet,
  targetUserId: string,
  targetHandle: string
): boolean {
  // Skip if the tweet is from the target account itself
  if (tweet.author_id === targetUserId) {
    return false;
  }

  // Skip if the tweet is from our logged user (avoid replying to ourselves)
  if (tweet.author_id === LOGGED_USER_ID) {
    return false;
  }

  // Case 1: Tweet mentions the target account
  const mentionsTarget = tweet.text
    .toLowerCase()
    .includes(`@${targetHandle.toLowerCase()}`);

  // Case 2: Tweet is a reply to the target account
  const isReplyToTarget = tweet.in_reply_to_user_id === targetUserId;

  return mentionsTarget || isReplyToTarget;
}

// Fetch recent tweets (mentions or posts) using Recent Search
async function fetchRecentTweets(
  query: string,
  sinceId?: string | null
): Promise<{
  tweets: XTweet[];
  users: { [id: string]: { username: string; name: string } };
  rateLimit: RateLimitStatus | null;
}> {
  try {
    const params: any = {
      query,
      "tweet.fields": "created_at,in_reply_to_user_id",
      "user.fields": "username,name",
      max_results: 100,
      expansions: "author_id",
    };
    if (sinceId) params.since_id = sinceId;

    const response: Axios.AxiosXHR<SearchResponse> = await axios.get(
      `${X_API_V2_BASE_URL}/tweets/search/recent`,
      {
        params,
        headers: { Authorization: `Bearer ${X_BEARER_TOKEN}` },
      }
    );

    const rateLimit: RateLimitStatus = {
      remaining: parseInt(response.headers["x-rate-limit-remaining"] || "0"),
      reset: parseInt(response.headers["x-rate-limit-reset"] || "0"),
    };

    const users = (response.data.includes?.users || []).reduce((acc, user) => {
      acc[user.id] = { username: user.username, name: user.name };
      return acc;
    }, {} as { [id: string]: { username: string; name: string } });

    return { tweets: response.data.data || [], users, rateLimit };
  } catch (error: any) {
    if (error.response?.status === 429) {
      const resetTime = parseInt(
        error.response.headers["x-rate-limit-reset"] || "0"
      );
      await waitForRateLimitReset(resetTime);
      return fetchRecentTweets(query, sinceId); // Retry
    }
    console.error("Error fetching recent tweets:", error.message);
    return { tweets: [], users: {}, rateLimit: null };
  }
}

// Set up streaming rules
async function setStreamRules(
  accountHandle: string,
  userId: string
): Promise<boolean> {
  try {
    const cleanHandle = accountHandle.startsWith("@")
      ? accountHandle.slice(1)
      : accountHandle;
    await axios.post(
      `${X_API_V2_BASE_URL}/tweets/search/stream/rules`,
      {
        add: [
          { value: `@${cleanHandle}`, tag: "mentions" },
          { value: `to:${cleanHandle}`, tag: "replies" },
        ],
      },
      {
        headers: { Authorization: `Bearer ${X_BEARER_TOKEN}` },
      }
    );
    return true;
  } catch (error: any) {
    console.error("Error setting stream rules:", error.message);
    return false;
  }
}

// Stream mentions and replies
async function streamTweets(
  accountHandle: string,
  userId: string,
  lastId: string | null
): Promise<string | null> {
  let latestId = lastId;
  let reconnectAttempts = 0;
  const cleanHandle = accountHandle.startsWith("@")
    ? accountHandle.slice(1)
    : accountHandle;

  const stream = async () => {
    try {
      const response: Axios.AxiosXHR<any> = await axios.get(
        `${X_API_V2_BASE_URL}/tweets/search/stream`,
        {
          params: {
            "tweet.fields": "created_at,in_reply_to_user_id",
            "user.fields": "username,name",
            expansions: "author_id",
          },
          headers: { Authorization: `Bearer ${X_BEARER_TOKEN}` },
          responseType: "stream",
        }
      );

      response.data.on("data", async (chunk: Buffer) => {
        try {
          const tweet: StreamTweet = JSON.parse(chunk.toString());
          if (!tweet.data) return;

          const user = tweet.includes?.users?.find(
            (u) => u.id === tweet.data.author_id
          );
          if (!user) return;

          const isReply = tweet.data.in_reply_to_user_id === userId;
          console.log(
            `[${tweet.data.created_at}] @${user.username}${
              isReply ? " (reply)" : ""
            }: ${tweet.data.text}`
          );

          // Check if we should reply to this tweet
          if (shouldReplyToTweet(tweet.data, userId, cleanHandle)) {
            console.log(`🤖 Auto-replying to tweet from @${user.username}`);
            await replyWithLoggedUser(tweet.data.id);
          }

          if (!latestId || BigInt(tweet.data.id) > BigInt(latestId)) {
            latestId = tweet.data.id;
            saveLastId(latestId);
          }
          reconnectAttempts = 0; // Reset on successful data
        } catch (error) {
          // Ignore keep-alive newlines or malformed chunks
        }
      });

      response.data.on("error", async (error: any) => {
        console.error("Stream error:", error.message);
        if (reconnectAttempts < MAX_STREAM_RECONNECT_ATTEMPTS) {
          reconnectAttempts++;
          console.log(`Reconnecting stream (attempt ${reconnectAttempts})...`);
          await new Promise((resolve) =>
            setTimeout(resolve, 1000 * reconnectAttempts)
          );
          await stream();
        } else {
          console.error(
            "Max reconnect attempts reached. Falling back to polling."
          );
        }
      });
    } catch (error: any) {
      console.error("Stream connection error:", error.message);
      if (reconnectAttempts < MAX_STREAM_RECONNECT_ATTEMPTS) {
        reconnectAttempts++;
        console.log(`Reconnecting stream (attempt ${reconnectAttempts})...`);
        await new Promise((resolve) =>
          setTimeout(resolve, 1000 * reconnectAttempts)
        );
        await stream();
      }
    }
  };

  await stream();
  return latestId;
}

async function replyWithLoggedUser(tweetId: string) {
  try {
    const url = `${X_BOT_BACKEND_URL}/reply`;
    console.log(url, "URL");
    const response = await axios.post(url, {
      loggedUserId: LOGGED_USER_ID,
      replyToTweetId: tweetId,
      useAI: true,
      customPrompt: "",
      // If useAI is true, no need to write the text.
      text: "",
    });
    console.log(`✅ Reply sent to tweet ${tweetId}`);
  } catch (error: any) {
    console.error(`❌ Failed to reply to tweet ${tweetId}:`, error.message);
  }
}

// Main function
async function monitorXData(accountHandle: string): Promise<void> {
  const cleanHandle = accountHandle.startsWith("@")
    ? accountHandle.slice(1)
    : accountHandle;
  let lastId = await loadLastId();

  // Get user ID for reply filtering
  const userId = await getUserId(cleanHandle);
  console.log("userId: ", userId);
  if (!userId) {
    console.error("Failed to get user ID. Exiting.");
    return;
  }

  // Initial fetch using Recent Search
  console.log("Fetching initial tweets...");
  const { tweets, users } = await fetchRecentTweets(
    `@${cleanHandle} OR to:${cleanHandle}`,
    lastId
  );

  tweets.forEach(async (tweet) => {
    const user = users[tweet.author_id];
    const isReply = tweet.in_reply_to_user_id === userId;
    console.log(
      `[${tweet.created_at}] @${user.username}${isReply ? " (reply)" : ""}: ${
        tweet.text
      }`
    );

    // Check if we should reply to this tweet
    if (shouldReplyToTweet(tweet, userId, cleanHandle)) {
      console.log(`🤖 Auto-replying to tweet from @${user.username}`);
      replyWithLoggedUser(tweet.id);
    }

    if (!lastId || BigInt(tweet.id) > BigInt(lastId)) {
      lastId = tweet.id;
      saveLastId(lastId);
    }
  });

  // Set up streaming rules
  const rulesSet = await setStreamRules(cleanHandle, userId);
  if (rulesSet) {
    console.log("Starting stream...");
    lastId = await streamTweets(cleanHandle, userId, lastId);
  }

  // Fallback to polling if streaming fails
  console.log("Starting fallback polling...");
  const poll = async () => {
    try {
      const { tweets, users, rateLimit } = await fetchRecentTweets(
        `@${cleanHandle} OR to:${cleanHandle}`,
        lastId
      );
      if (tweets.length > 0) {
        console.log(`New tweets for @${cleanHandle}:`);
        tweets.forEach((tweet) => {
          const user = users[tweet.author_id];
          const isReply = tweet.in_reply_to_user_id === userId;
          console.log(
            `[${tweet.created_at}] @${user.username}${
              isReply ? " (reply)" : ""
            }: ${tweet.text}`
          );

          // Check if we should reply to this tweet
          if (shouldReplyToTweet(tweet, userId, cleanHandle)) {
            console.log(`🤖 Auto-replying to tweet from @${user.username}`);
            replyWithLoggedUser(tweet.id);
          }

          if (!lastId || BigInt(tweet.id) > BigInt(lastId)) {
            lastId = tweet.id;
            saveLastId(lastId);
          }
        });
      }
      if (rateLimit) {
        console.log(
          `Rate limit: ${
            rateLimit.remaining
          } requests remaining, resets at ${new Date(rateLimit.reset * 1000)}`
        );
      }
    } catch (error: any) {
      console.error("Polling error:", error.message);
    }
  };

  await poll();
  setIntervalAsync(poll, POLL_INTERVAL_MS);
}

// Example usage
const targetAccount = "@0xcitrine"; // Replace with desired account handle
monitorXData(targetAccount).catch((error) => console.error("Error:", error));
