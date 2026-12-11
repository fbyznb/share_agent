package post.controller;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;




import post.controller.dto.InsertResponse;
import post.controller.dto.SelectResponse;
import post.controller.dto.UpdateResponse;
import post.service.ChatService;
import post.service.PostService;

@RestController
@RequestMapping("/post")
public class PostController {

    @Autowired
    private PostService postService;

    @Autowired
    private ChatService chatService;

    @RequestMapping(path = "/insertPost")
    public InsertResponse insertPost(
            @RequestParam(value = "userId", required = false) Long userId,
            @RequestParam(value = "title", required = false) String title) {
        return postService.insertPost(userId, title);
    }

    @RequestMapping(path = "/selectContentByPost")
    public UpdateResponse selectContentByPost(
            @RequestParam(value = "postId", required = false) Long postId) {
        return postService.selectContentByPost(postId);
    }

    @RequestMapping(path = "/publishContent")
    public boolean publishContent(
            @RequestParam(value = "content", required = false) String content,
            @RequestParam(value = "postId", required = false) Long postId,
            @RequestParam(value = "version", required = false) Integer version,
            @RequestParam(value = "status", required = false) Integer status) {
        return postService.publishContent(content, postId, version, status);
    }

    @GetMapping(path = "/selectPost")
    public SelectResponse selectPost(@RequestParam(value = "postId", required = false) Long postId) {
        if (postId == null) {
            return null;
        }
        return postService.selectPost(postId);
    }

    @RequestMapping(path = "/chat", method = {RequestMethod.POST, RequestMethod.GET},
            produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter chat(
            @RequestParam("userId") Long userId,
            @RequestParam("conversationId") Long conversationId,
            @RequestParam("question") String question,
            @RequestParam("postId") Long postId,
            @RequestParam("version") Integer version) {
        return chatService.chat(userId, conversationId, question, postId, version);
    }

    @PostMapping(path = "/createConversation")
    public Long createConversation(
            @RequestParam("userId") Long userId,
            @RequestParam("postId") Long postId) {
        return chatService.createConversation(userId, postId);
    }
}
