import {
  type KeyboardEvent,
  type PointerEvent,
  type ReactNode,
  type RefObject,
  useEffect,
  useRef,
  useState,
} from "react";

import { formatPosition } from "./format";
import { Icon } from "./Icons";
import type { Position } from "./position";
import { SeekBar } from "./SeekBar";
import { useFullScreen } from "./useFullScreen";
import type { Playback } from "./usePlayback";
import { usePlayerState } from "./usePlayerState";

const HIDE_AFTER = 3_000;
const SEEK_STEP = 5;
const VOLUME_STEP = 0.1;

type Props = {
  playback: Playback;
  position: RefObject<Position>;
  isHidden: boolean;
  /** Without them, whatever is in the box has it for itself. */
  hasControls: boolean;
  /** The menu for the quality, if there is a choice. */
  quality: ReactNode;
  /** The source, and what there is to say about it. It stays visible in full screen. */
  children: ReactNode;
};

/** The video with its controls. They stay the same when the source changes. */
export function PlayerBox(props: Props) {
  const { playback, position, isHidden, hasControls, quality, children } = props;
  const { player, handlers } = playback;
  const box = useRef<HTMLDivElement>(null);
  const { state, toggle, seek, setVolume, toggleSound } = usePlayerState(player, position);
  const fullScreen = useFullScreen(box, player);
  const { isAwake, wake, sleep } = useAwake();
  const lastPointer = useRef("mouse");

  function onPointer({ pointerType, type, target }: PointerEvent) {
    if (type === "pointerdown") lastPointer.current = pointerType;
    // A tap on the picture shows or hides the controls, once it is a click.
    if (pointerType !== "touch" || target !== player.current) wake();
  }

  function onPictureClick() {
    if (lastPointer.current !== "touch") {
      toggle();
    } else if (isAwake) {
      sleep();
    } else {
      wake();
    }
  }

  function onKeyDown(event: KeyboardEvent) {
    const { key, target, defaultPrevented, ctrlKey, metaKey, altKey } = event;
    if (!hasControls || defaultPrevented || ctrlKey || metaKey || altKey) return;
    wake();
    switch (key.toLowerCase()) {
      case " ":
        // The browser already presses it.
        if (target instanceof HTMLButtonElement) return;
        toggle();
        break;
      case "k":
        toggle();
        break;
      case "arrowleft":
        seek(state.time - SEEK_STEP);
        break;
      case "arrowright":
        seek(state.time + SEEK_STEP);
        break;
      case "arrowup":
        setVolume(state.volume + VOLUME_STEP);
        break;
      case "arrowdown":
        setVolume(state.volume - VOLUME_STEP);
        break;
      case "m":
        toggleSound();
        break;
      case "f":
        fullScreen.toggle();
        break;
      default:
        return;
    }
    event.preventDefault();
  }

  const isIdle = !state.isPaused && !isAwake;
  return (
    <div
      ref={box}
      className={isIdle ? "player idle" : "player"}
      hidden={isHidden}
      style={{ aspectRatio: state.shape }}
      // A click on the picture brings the focus here, and with it the keys.
      tabIndex={-1}
      onKeyDown={onKeyDown}
      onPointerDown={onPointer}
      onPointerMove={onPointer}
      onPointerLeave={({ pointerType }) => pointerType === "mouse" && sleep()}
    >
      <video
        ref={player}
        playsInline
        onClick={onPictureClick}
        onDoubleClick={() => lastPointer.current !== "touch" && fullScreen.toggle()}
        {...handlers}
      />
      {hasControls && state.isWaiting && <div className="spinner" />}
      {children}
      {hasControls && (
        <div className="controls">
          <SeekBar state={state} onSeek={seek} />
          <div className="buttons">
            <button type="button" aria-label={state.isPaused ? "Play" : "Pause"} onClick={toggle}>
              <Icon name={state.isPaused ? "play" : "pause"} />
            </button>
            <button
              type="button"
              aria-label={state.isMuted ? "Turn the sound on" : "Turn the sound off"}
              onClick={toggleSound}
            >
              <Icon name={state.isMuted ? "muted" : "sound"} />
            </button>
            <input
              className="volume"
              type="range"
              aria-label="Volume"
              min={0}
              max={1}
              step={0.05}
              value={state.isMuted ? 0 : state.volume}
              onChange={(event) => setVolume(event.currentTarget.valueAsNumber)}
              onKeyDown={(event) => event.key.startsWith("Arrow") && event.stopPropagation()}
            />
            <span className="time">
              {formatPosition(Math.floor(state.time))}
              <span> / {formatPosition(Math.floor(state.length))}</span>
            </span>
            {quality}
            <button
              type="button"
              aria-label={fullScreen.isFull ? "Leave full screen" : "Full screen"}
              onClick={fullScreen.toggle}
            >
              <Icon name={fullScreen.isFull ? "leaveFullScreen" : "enterFullScreen"} />
            </button>
          </div>
        </div>
      )}
    </div>
  );
}

/** Whether somebody has moved or pressed something in the last seconds. */
function useAwake() {
  const [isAwake, setIsAwake] = useState(false);
  const timer = useRef<number>(undefined);

  useEffect(() => () => window.clearTimeout(timer.current), []);

  function sleep() {
    window.clearTimeout(timer.current);
    setIsAwake(false);
  }

  function wake() {
    window.clearTimeout(timer.current);
    timer.current = window.setTimeout(() => setIsAwake(false), HIDE_AFTER);
    setIsAwake(true);
  }

  return { isAwake, wake, sleep };
}
