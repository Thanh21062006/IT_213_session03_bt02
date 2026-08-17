# BÁO CÁO BÀI TẬP: ĐỌC HIỂU & DÒ LỖI — ENDPOINT STREAM "GIẢ SSE"

## Phần 1: Tiêu đề bài tập và Yêu cầu đề bài

### 1.1. Tiêu đề
**Bài 2: Đọc hiểu & Dò lỗi — Endpoint Stream “giả SSE”**

### 1.2. Bối cảnh & Yêu cầu đề bài
Học viên triển khai một chatbot tra cứu quy trình thông quan cho công ty vận tải R-Logistics. Do câu trả lời của LLM thường khá dài và mất từ 15–20 giây để hoàn thành, học viên muốn sử dụng Stream API kết hợp Server-Sent Events (SSE) để trả chữ về dần cho client. Tuy nhiên, sau khi viết đoạn code REST Controller dưới đây, client phản hồi rằng chữ không xuất hiện dần dần mà họ vẫn phải chờ 20 giây để nhận toàn bộ câu trả lời cùng một lúc (blocking).

**Mã nguồn lỗi ban đầu:**
```java
@GetMapping("/api/v1/ai/stream")
public Flux<String> getStreamResponse(@RequestParam String message) {
    return chatModel.stream(new Prompt(message))
            .map(response -> response.getResult().getOutput().getText());
}
```

**Yêu cầu báo cáo:**
- Chỉ ra nguyên nhân lỗi cốt lõi khiến endpoint hoạt động như một REST API chặn đồng bộ (blocking) thông thường thay vì một SSE stream thực thụ.
- Giải trình kỹ thuật chi tiết về cơ chế stream SSE của WebFlux.
- Đoạn mã Java Controller hoàn chỉnh sau khi tự tay sửa, đảm bảo chạy đúng SSE.

---

## Phần 2: Nội dung cuộc trò chuyện thực tế với AI

### Người dùng (Prompt):
> Chào AI, tôi đang triển khai tính năng streaming câu trả lời từ AI ChatModel cho một chatbot của công ty vận tải R-Logistics bằng Spring WebFlux. Tôi trả về một `Flux<String>` từ controller nhưng phía Client vẫn phản hồi là phải đợi tầm 15-20 giây mới nhận được toàn bộ câu trả lời cùng lúc chứ không thấy chữ xuất hiện dần dần (tính năng streaming bị vô hiệu hóa).
>
> Dưới đây là đoạn code Controller của tôi:
> ```java
> @GetMapping("/api/v1/ai/stream")
> public Flux<String> getStreamResponse(@RequestParam String message) {
>     return chatModel.stream(new Prompt(message))
>             .map(response -> response.getResult().getOutput().getText());
> }
> ```
>
> Bạn hãy phân tích lỗi, giải thích cơ chế truyền dữ liệu stream Server-Sent Events (SSE) của Spring WebFlux và viết lại mã nguồn Java Controller hoàn chỉnh giúp tôi nhé.

### AI phản hồi:

Chào bạn! Vấn đề bạn gặp phải rất phổ biến khi làm việc với Spring WebFlux và Streaming API. Tôi xin phân tích chi tiết nguyên nhân, giải thích cơ chế vận hành và cung cấp mã nguồn tối ưu chuẩn SSE dưới đây.

### 1. Nguyên nhân lỗi cốt lõi (Why it blocks)

Nguyên nhân chính là bạn **thiếu cấu hình thuộc tính `produces = MediaType.TEXT_EVENT_STREAM_VALUE`** trong annotation `@GetMapping`.

- **Cơ chế xử lý mặc định:** Khi bạn không định nghĩa rõ Content-Type cho endpoint trả về một `Flux<String>`, Spring WebFlux sẽ ngầm định dạng đầu ra là `application/json`.
- **Vấn đề của JSON Array:** Định dạng JSON tiêu chuẩn yêu cầu tính đóng gói toàn vẹn (phải có ký tự mở `[` và đóng `]` cùng với dấu phẩy phân tách các phần tử). Do đó, Spring WebFlux buộc phải đợi luồng `Flux` hoàn tất toàn bộ phần tử (tín hiệu `onComplete`), gom tất cả các chunk dữ liệu vào một mảng JSON lớn trong bộ đệm (buffer) rồi mới gửi một lượt về Client.
- Kết quả là Client nhận dữ liệu dưới dạng đồng bộ chặn (blocking), mất hoàn toàn trải nghiệm real-time của một chatbot.
- Ngoài ra, việc gọi trực tiếp `response.getResult().getOutput().getText()` mà không thực hiện kiểm tra giá trị null-safety có thể dẫn tới lỗi `NullPointerException` (NPE) làm sập dòng dữ liệu stream giữa chừng.

---

### 2. Giải trình kỹ thuật: Cơ chế Stream SSE của Spring WebFlux

Server-Sent Events (SSE) là một tiêu chuẩn của HTML5 cho phép Server chủ động đẩy dữ liệu thời gian thực (real-time push) về Client qua một kết nối HTTP duy nhất và tồn tại lâu dài.

- **Định dạng SSE đúng chuẩn:** Để thiết lập một kết nối SSE, Server phải gửi một HTTP response header với `Content-Type: text/event-stream` cùng với cấu hình giữ kết nối (`Connection: keep-alive`) và vô hiệu hóa cache (`Cache-Control: no-cache`).
- **Cấu trúc dữ liệu:** Dữ liệu truyền đi dưới dạng text thuần được phân tách bởi các ký tự xuống dòng kép (`\n\n`). Mỗi block dữ liệu bắt đầu bằng tiền tố `data:`:
  ```text
  data: Xin

  data: chào

  data: R-Logistics
  ```
- **Vai trò của WebFlux:** Khi bạn cấu hình `produces = MediaType.TEXT_EVENT_STREAM_VALUE`, Spring WebFlux hiểu rằng nó cần chuyển sang cơ chế Reactive Stream đẩy (push-based). Mỗi khi upstream (ở đây là LLM của Spring AI) phát ra (emit) một phần tử dữ liệu mới, WebFlux lập tức format phần tử đó thành chuẩn `data: <nội dung>\n\n` và đẩy xuống mạng (flush) ngay lập tức tới Client mà không chờ đệm hay gom cụm.

---

### 3. Tự tay viết lại và tối ưu hóa mã nguồn Java Controller

Dưới đây là code Java Controller hoàn chỉnh được tối ưu hóa để chạy đúng chuẩn SSE, có xử lý null-safety và bắt lỗi luồng an toàn:

```java
package com.rlogistics.ai.controller;

import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@RestController
public class ChatStreamController {

    private static final Logger log = LoggerFactory.getLogger(ChatStreamController.class);
    private final ChatModel chatModel;

    // Constructor Injection
    public ChatStreamController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    /**
     * Endpoint Stream quy trình thông quan R-Logistics dùng chuẩn Server-Sent Events (SSE)
     */
    @GetMapping(value = "/api/v1/ai/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> getStreamResponse(@RequestParam String message) {
        log.info("Yêu cầu xử lý stream cho câu hỏi: {}", message);

        return chatModel.stream(new Prompt(message))
                // 1. Trích xuất text an toàn, tránh NullPointerException
                .map(response -> {
                    try {
                        if (response.getResult() != null 
                                && response.getResult().getOutput() != null 
                                && response.getResult().getOutput().getText() != null) {
                            return response.getResult().getOutput().getText();
                        }
                    } catch (Exception e) {
                        log.error("Lỗi trích xuất chunk từ LLM: ", e);
                    }
                    return "";
                })
                // 2. Lọc bỏ các chunk trống
                .filter(text -> !text.isEmpty())
                // 3. Đóng gói dữ liệu đúng chuẩn ServerSentEvent
                .map(text -> ServerSentEvent.<String>builder()
                        .data(text)
                        .build())
                // 4. Quản lý và xử lý lỗi trong luồng để client không bị ngắt đột ngột
                .onErrorResume(e -> {
                    log.error("Lỗi phát sinh trong quá trình stream: ", e);
                    return Flux.just(ServerSentEvent.<String>builder()
                            .event("error")
                            .data("Đã xảy ra lỗi hệ thống khi truyền tải dữ liệu. Vui lòng thử lại!")
                            .build());
                });
    } 
}
```

### Điểm cải tiến và tối ưu trong mã nguồn mới:
1. **`produces = MediaType.TEXT_EVENT_STREAM_VALUE`**: Bắt buộc phải có để báo cho framework sử dụng định dạng `text/event-stream` và ngăn chặn cơ chế blocking buffer mặc định.
2. **Đóng gói bằng `ServerSentEvent<String>`**: Cung cấp cấu trúc chuẩn hóa cho SSE bao gồm cả khả năng chỉ định ID, loại event (như event: `error` để Client xử lý giao diện dễ dàng hơn).
3. **Xử lý Null-safety và Chuỗi rỗng**: Giúp tăng độ tin cậy của ứng dụng khi giao tiếp với LLM vốn có dữ liệu đầu ra không đồng nhất.
4. **Phương thức `onErrorResume`**: Đảm bảo lỗi kết nối hay lỗi từ phía LLM được gửi về Client một cách lịch sự, tránh hiện tượng sập kết nối không rõ nguyên nhân ở phía client.

---

### Người dùng (Prompt):
> Tuyệt vời! Sau khi sửa đúng như bạn hướng dẫn, chatbot của R-Logistics đã chạy stream mượt mà, chữ hiện ra ngay lập tức sau 1 giây đầu tiên và phản hồi liên tục. Cảm ơn sự hỗ trợ chuyên sâu của bạn!

### AI phản hồi:
> Rất vui khi biết hệ thống của bạn đã hoạt động trơn tru! Việc xử lý luồng phản hồi bất đồng bộ (Reactive Programming) luôn đòi hỏi cấu hình đúng Header để tối ưu hóa truyền dẫn. Chúc R-Logistics vận hành hệ thống thành công!