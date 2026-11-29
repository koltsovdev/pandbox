export type VoicePhase =
  | "idle"
  | "permission"
  | "recording"
  | "transcribing"
  | "error";

/**
 * The terminal input captured at Start. The controller never selects
 * another terminal: paste goes through the gate captured by this target.
 */
export type VoiceTarget<Resource = unknown> = {
  terminalId: string;
  resource: Resource;
  /** Pastes through the captured gate; false once any revision changed. */
  paste: (text: string) => boolean;
  /** Keeps the captured gate open while the microphone prompt has focus. */
  holdFocus: () => () => void;
};

/** A transcript that was not inserted automatically. Memory only. */
export type VoiceResult = {
  id: string;
  terminalId: string;
  resource: unknown;
  text: string;
};

export type VoiceSnapshot = {
  phase: VoicePhase;
  startedAt: number;
  message: string;
  notice: string;
  results: readonly VoiceResult[];
  controls: number;
};

export type VoiceDependencies = {
  getUserMedia: (constraints: MediaStreamConstraints) => Promise<MediaStream>;
  createRecorder: (stream: MediaStream, mimeType: string) => MediaRecorder;
  transcribe: (
    audio: Blob,
    fileName: string,
    signal: AbortSignal,
  ) => Promise<{ text: string }>;
  now?: () => number;
  events?: Pick<Window, "addEventListener" | "removeEventListener">;
};
