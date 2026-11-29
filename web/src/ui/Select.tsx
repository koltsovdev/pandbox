import { Combobox, useCombobox } from "@mantine/core";
import { Fragment, useEffect, useId, useMemo, useState, type ReactNode, type Ref } from "react";
import { ListboxOption } from "./ListboxOption";
import "./Input.css";
import "./Select.css";

export type SelectOption = {
  value: string;
  title: ReactNode;
  symbol?: ReactNode;
  description?: ReactNode;
  meta?: ReactNode;
  disabled?: boolean;
};

type SelectProps = {
  id?: string;
  label: string;
  describedBy?: string;
  searchLabel?: string;
  optionsLabel?: string;
  value: string | null;
  display: ReactNode;
  getOptions: (query: string) => {
    groups: { label?: string; options: SelectOption[] }[];
    message?: ReactNode;
  };
  onChange: (value: string) => void;
  onSearchChange?: (query: string) => void;
  disabled?: boolean;
  loading?: boolean;
  footer?: ReactNode;
  className?: string;
  triggerRef?: Ref<HTMLButtonElement>;
};

export function Select({
  id, label, describedBy, searchLabel, optionsLabel = label, value, display, getOptions, onChange, onSearchChange,
  disabled, loading, footer, className, triggerRef,
}: SelectProps) {
  const listID = useId();
  const valueID = useId();
  const [query, setQuery] = useState("");
  const [activeOptionID, setActiveOptionID] = useState<string | null>(null);
  function changeQuery(next: string) {
    setQuery(next);
    onSearchChange?.(next);
  }
  const store = useCombobox({
    loop: false,
    onDropdownOpen: () => {
      if (searchLabel) store.focusSearchInput();
    },
    onDropdownClose: source => {
      store.resetSelectedOption();
      setActiveOptionID(null);
      changeQuery("");
      if (source === "keyboard") store.focusTarget();
    },
  });
  const { dropdownOpened, selectActiveOption, selectFirstOption } = store;
  const { groups, message, optionOrder } = useMemo(() => {
    const result = dropdownOpened ? getOptions(query) : { groups: [], message: undefined };
    const order = result.groups.map(({ label, options }) => ({
      label,
      options: options.map(({ value, disabled }) => ({ value, disabled: Boolean(disabled) })),
    }));
    return { ...result, optionOrder: JSON.stringify(order) };
  }, [dropdownOpened, getOptions, query]);
  useEffect(() => {
    if (!dropdownOpened) return;
    setActiveOptionID(query ? selectFirstOption() : selectActiveOption());
  }, [dropdownOpened, optionOrder, query, selectActiveOption, selectFirstOption, value]);

  // Mantine owns the highlight and navigation. Announce the ID from its store
  // for programmatic selection as well as arrow keys.
  function announce(select: () => string | null) {
    return () => {
      const id = select();
      setActiveOptionID(id);
      return id;
    };
  }
  const searchableStore = {
    ...store,
    selectActiveOption: announce(selectActiveOption),
    selectNextOption: announce(store.selectNextOption),
    selectPreviousOption: announce(store.selectPreviousOption),
  };
  const renderOption = (option: SelectOption) => (
    <Combobox.Option key={option.value} value={option.value} active={option.value === value}
      aria-selected={option.value === value} disabled={option.disabled} aria-disabled={option.disabled}
      className="ui-select-option">
      <ListboxOption as="span" title={option.title} symbol={option.symbol}
        description={option.description} meta={option.meta} />
    </Combobox.Option>
  );

  return (
    <div className={["ui-select", className].filter(Boolean).join(" ")} onBlur={event => {
      if (!event.currentTarget.contains(event.relatedTarget)) store.closeDropdown();
    }}>
      <Combobox store={searchableStore} withinPortal={false} position="bottom-start" width="target"
        offset={5.6} middlewares={{ flip: false, shift: false }} transitionProps={{ duration: 0 }}
        onOptionSubmit={next => {
          onChange(next);
          store.closeDropdown();
          store.focusTarget();
        }}>
        <Combobox.Target targetType="button" withAriaAttributes={false}>
          <button id={id} ref={triggerRef} className="form-field-control ui-select-trigger" type="button"
            aria-label={label} aria-describedby={describedBy ? `${valueID} ${describedBy}` : valueID}
            role={searchLabel ? undefined : "combobox"}
            aria-activedescendant={!searchLabel && dropdownOpened ? activeOptionID ?? undefined : undefined}
            aria-expanded={store.dropdownOpened}
            aria-haspopup="listbox" aria-controls={store.dropdownOpened ? listID : undefined}
            disabled={disabled} onClick={() => store.toggleDropdown("mouse")}>
            <span className="ui-select-value" id={valueID}>{display}</span>
            <span className="ui-select-chevron" aria-hidden="true" />
          </button>
        </Combobox.Target>
        <Combobox.Dropdown className="ui-select-dropdown">
          {searchLabel && <Combobox.Search value={query} onChange={event => changeQuery(event.currentTarget.value)}
            aria-label={searchLabel} placeholder={searchLabel} role="combobox" type="search"
            aria-autocomplete="list" aria-expanded={dropdownOpened}
            aria-controls={dropdownOpened ? listID : undefined}
            aria-activedescendant={dropdownOpened ? activeOptionID ?? undefined : undefined}
            classNames={{ wrapper: "ui-select-search-wrapper", input: "form-field-control ui-select-search" }}
            rightSectionWidth="2rem" rightSectionPointerEvents="auto"
            rightSectionProps={{ className: "ui-select-search-actions" }}
            rightSection={query && <Combobox.ClearButton type="button" tabIndex={0}
              aria-hidden={false} aria-label="Clear search" size="xs" className="ui-select-clear"
              style={{ background: "transparent" }} onClear={() => {
                store.searchRef.current?.focus();
                changeQuery("");
              }} />} />}
          <Combobox.Options id={listID} className="ui-select-options" aria-label={optionsLabel} aria-busy={loading}>
            {groups.map(({ label: title, options }, index) => title
              ? <Combobox.Group key={title} label={title}>{options.map(renderOption)}</Combobox.Group>
              : <Fragment key={index}>{options.map(renderOption)}</Fragment>)}
          </Combobox.Options>
          {message && <p className="ui-select-message" role="status">{message}</p>}
          {footer}
        </Combobox.Dropdown>
      </Combobox>
    </div>
  );
}
