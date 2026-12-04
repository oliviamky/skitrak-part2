# AI Usage Reflection — CS6650 Assignment 1

## 1. Where and How I Used AI

I used ChatGPT throughout Assignment 1 mainly for debugging, analyzing performance results, and reviewing my system design.

## 2. AI Suggestions I Accepted

### Accepted Suggestion 1: Analyze system architecture and README suggestion

I gave chatGpt all my codes and asked it to generate an architecture diagram for my application. Also wanted some suggestion for the README file.
For example, using the ``` bash ``` in README.md was learned from ChatGPT. 

### Accepted Suggestion 2: Clock Synchronization for WebSocket Latency

During the initial WebSocket testing, I noticed that some latency measurements were negative.

Since WebSocket push latency was calculated by subtracting the server timestamp from the client receipt timestamp, the measurements depended on the clocks of both machines.

After discussing the issue with AI, I accepted the suggestion to check and synchronize the Mac client's clock using SNTP.

After clock synchronization, the measured WebSocket push latency became more reasonable.

Even though professor have gone through the concept of NTP, but I didn't know how to use it in application.

After this, I understand how to truly apply the concept of clock synchronization. 

## 3. AI Suggestions I Rejected or Corrected

### Rejected Suggestion 1: Generating Excel Charts with Java

For Part 2, I needed to generate a line chart showing HTTP ingest throughput in 10-second intervals.

AI suggested using Apache POI to automatically generate an Excel file containing the chart. Although this was technically possible, it required adding another dependency and additional Java code.

I didn't know how to generate an Excel chart by using Java, for the code that chatGpt provided seemed too much to me.

I don't want use use any code that the AI provided without truly understand it. And the amount of code was too much to me.

I decided that implementing Excel chart generation in Java was unnecessary. Generate an excel chart manually is sufficient to me.

I rejected this suggestion because it added complexity without improving the core functionality or performance of the system.

### Corrected Suggestion 2: Little's Law Throughput Prediction

I talked a lot with ChatGpt. While doing the analysis, I needed to make prediction for Little's Law. I was kind of confused by what data should I use besides the number of threads.
Initially, AI suggested using the average HTTP latency from my 200-thread benchmark to predict throughput for other thread counts.

However, after reviewing the assignment instructions, I realized that the prediction was supposed to begin with measuring a single swipe request's round-trip time and accounting for connection overhead.

I corrected this approach by measuring a single HTTP POST request from my Mac to the EC2 server using `curl`.


## 4. A Decision I Had to Reason Through Myself

### Improve the performance and efficiency

I encountered a lot of difficulties during my implementation. My program was running really slow at first. I didn't know why.

I asked ChatGpt for suggestion, it asked me to view the CPU usage and CPU credit balance from EC2.
It also asked me to run a lot of analysis from terminal. To determine the performance of my thread. Which I spent some quite amounts of time and still not getting any improvements. 

It was convincing me that my program is fast enough. It was the best I could make.

However, based on my estimation using the Little's Law, I should be able to reach 6800 requests by 200 threads. But I was actually getting 5288 req/s.
It was frustrated. 

I had to do a lot of research online myself. Asked a lot of questions back and force with ChatGPT and doing more research.

Instead of using HTTP client with HTTP request, I switched to Apache HttpClient Connection Pooling. I actually did asked ChatGPT advice before switching to Apache HttpClient. It told me that it won't make too much difference. 

However, after my research, HTTP Client do have higher latency and high CPU utilization compare to Connection Pooling.

After I switched from HTTP client to Apache HttpClient based on my research result, my application throughput improved significantly from 5288 req/s to 9385 req/s. 
