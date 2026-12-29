import { type ComponentProps, useRef } from "react";

import { useFocusHeir } from "./useFocusHeir";

type Props = ComponentProps<"button"> & {
  findHeir: (leaving: HTMLElement) => HTMLElement | null | undefined;
};

/** One that goes away once there is nothing left to do. */
export function FleetingButton({ findHeir, ...rest }: Props) {
  const button = useRef<HTMLButtonElement>(null);
  useFocusHeir(button, findHeir);
  return <button ref={button} type="button" className="button" {...rest} />;
}
